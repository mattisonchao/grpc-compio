/*
 *
 * Copyright 2025 gRPC authors.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 *
 */
// Adapted from tonic 0.14.11 src/codec/compression.rs for grpc-compio: whole
// messages in and out, and a limit on the decompressed size.

//! Message compression: the encodings a call may name in `grpc-encoding`.
//!
//! Each encoding is behind a cargo feature of its name: `gzip`, `deflate`
//! (zlib) and `zstd`. With none of them, [`CompressionEncoding`] has no
//! values, and only `identity` is spoken.

use std::borrow::Cow;
use std::fmt;
#[cfg(any(feature = "gzip", feature = "deflate", feature = "zstd"))]
use std::io::Read;
#[cfg(any(feature = "gzip", feature = "deflate"))]
use std::io::Write;

use bytes::{BufMut, Bytes, BytesMut};
use http::{HeaderMap, HeaderName, HeaderValue};

use crate::Status;
use crate::metadata::MetadataValue;

/// The header that names a call's encoding in each direction.
pub(crate) const ENCODING_HEADER: HeaderName = HeaderName::from_static("grpc-encoding");
/// The header that lists the encodings a peer accepts.
pub(crate) const ACCEPT_ENCODING_HEADER: HeaderName =
    HeaderName::from_static("grpc-accept-encoding");

/// The encodings enabled on a server or a client, in order.
#[derive(Debug, Default, Clone, Copy)]
pub struct EnabledCompressionEncodings {
    inner: [Option<CompressionEncoding>; 3],
}

impl EnabledCompressionEncodings {
    /// Enables `encoding`, at the end of the list.
    pub fn enable(&mut self, encoding: CompressionEncoding) {
        for e in self.inner.iter_mut() {
            match e {
                Some(e) if *e == encoding => return,
                None => {
                    *e = Some(encoding);
                    return;
                }
                _ => continue,
            }
        }
    }

    /// Removes the last encoding.
    pub fn pop(&mut self) -> Option<CompressionEncoding> {
        self.inner
            .iter_mut()
            .rev()
            .find(|entry| entry.is_some())?
            .take()
    }

    /// Whether `encoding` is enabled.
    pub fn is_enabled(&self, encoding: CompressionEncoding) -> bool {
        self.inner.contains(&Some(encoding))
    }

    /// Whether no encoding is enabled.
    pub fn is_empty(&self) -> bool {
        self.inner.iter().all(|e| e.is_none())
    }

    /// The value of `grpc-accept-encoding` for these encodings: each of them,
    /// then `identity`. None when none is enabled.
    pub(crate) fn into_accept_encoding_header_value(self) -> Option<HeaderValue> {
        let mut value = BytesMut::new();
        for encoding in self.inner.into_iter().flatten() {
            value.put_slice(encoding.as_str().as_bytes());
            value.put_u8(b',');
        }
        if value.is_empty() {
            return None;
        }
        value.put_slice(b"identity");
        Some(HeaderValue::from_maybe_shared(value.freeze()).expect("encoding names are tokens"))
    }
}

/// The compression encodings grpc-compio supports, each behind the cargo
/// feature of its name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CompressionEncoding {
    /// gzip (RFC 1952), feature `gzip`.
    #[cfg(feature = "gzip")]
    Gzip,
    /// deflate in zlib's format (RFC 1950), feature `deflate`.
    #[cfg(feature = "deflate")]
    Deflate,
    /// Zstandard (RFC 8878), feature `zstd`.
    #[cfg(feature = "zstd")]
    Zstd,
}

impl CompressionEncoding {
    /// Every encoding built in.
    pub(crate) const ENCODINGS: &'static [CompressionEncoding] = &[
        #[cfg(feature = "gzip")]
        CompressionEncoding::Gzip,
        #[cfg(feature = "deflate")]
        CompressionEncoding::Deflate,
        #[cfg(feature = "zstd")]
        CompressionEncoding::Zstd,
    ];

    /// The encoding to send with, from the peer's `grpc-accept-encoding`:
    /// the first one it lists that is `enabled`.
    pub(crate) fn from_accept_encoding_header(
        map: &HeaderMap,
        enabled: EnabledCompressionEncodings,
    ) -> Option<Self> {
        if enabled.is_empty() {
            return None;
        }
        map.get_all(ACCEPT_ENCODING_HEADER)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(',').map(str::trim))
            .find_map(|name| {
                Self::ENCODINGS
                    .iter()
                    .copied()
                    .find(|e| e.as_str() == name && enabled.is_enabled(*e))
            })
    }

    /// The encoding the peer's messages use, from its `grpc-encoding` (the
    /// last value counts, as in grpc-go). `None` is `identity`.
    ///
    /// An encoding that isn't `enabled` fails with `Unimplemented`, and the
    /// status carries the `grpc-accept-encoding` to answer with, as the gRPC
    /// compression spec asks.
    pub(crate) fn from_encoding_header(
        map: &HeaderMap,
        enabled: EnabledCompressionEncodings,
    ) -> Result<Option<Self>, Status> {
        let Some(value) = map.get_all(ENCODING_HEADER).iter().next_back() else {
            return Ok(None);
        };
        let name = value.as_bytes();
        if matches!(name, b"" | b"identity") {
            return Ok(None);
        }
        if let Some(encoding) = Self::ENCODINGS
            .iter()
            .copied()
            .find(|e| e.as_str().as_bytes() == name && enabled.is_enabled(*e))
        {
            return Ok(Some(encoding));
        }
        let name = match std::str::from_utf8(name) {
            Ok(s) => Cow::Borrowed(s),
            Err(_) => Cow::Owned(format!("{name:?}")),
        };
        let mut status = Status::unimplemented(format!(
            "Content is compressed with `{name}` which isn't supported"
        ));
        let accepted = enabled
            .into_accept_encoding_header_value()
            .map(MetadataValue::unchecked_from_header_value)
            .unwrap_or_else(|| MetadataValue::from_static("identity"));
        status
            .metadata_mut()
            .insert("grpc-accept-encoding", accepted);
        Err(status)
    }

    /// The name of the encoding in `grpc-encoding`.
    pub fn as_str(self) -> &'static str {
        match self {
            #[cfg(feature = "gzip")]
            CompressionEncoding::Gzip => "gzip",
            #[cfg(feature = "deflate")]
            CompressionEncoding::Deflate => "deflate",
            #[cfg(feature = "zstd")]
            CompressionEncoding::Zstd => "zstd",
        }
    }

    pub(crate) fn into_header_value(self) -> HeaderValue {
        HeaderValue::from_static(self.as_str())
    }
}

impl fmt::Display for CompressionEncoding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Whether one message of a stream is compressed, as tonic's.
///
/// A handler sets it on a response to turn compression off for that
/// response alone.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum SingleMessageCompressionOverride {
    /// As the call is: compressed when the call has an encoding. The default.
    #[default]
    Inherit,
    /// Not compressed, even when the call has an encoding.
    Disable,
}

/// `message` compressed with `encoding`.
#[allow(unused_variables)] // With no encoding built in.
pub(crate) fn compress(encoding: CompressionEncoding, message: &[u8]) -> Result<Bytes, Status> {
    #[cfg(any(feature = "gzip", feature = "deflate", feature = "zstd"))]
    let failed = |err: std::io::Error| Status::internal(format!("failed to compress: {err}"));
    // A guess of the compressed size; the buffer grows if it is short.
    #[cfg(any(feature = "gzip", feature = "deflate"))]
    let out = Vec::with_capacity(message.len() / 2 + 64);
    let compressed: Vec<u8> = match encoding {
        #[cfg(feature = "gzip")]
        CompressionEncoding::Gzip => {
            let mut encoder = flate2::write::GzEncoder::new(out, flate2::Compression::new(6));
            encoder.write_all(message).map_err(failed)?;
            encoder.finish().map_err(failed)?
        }
        #[cfg(feature = "deflate")]
        CompressionEncoding::Deflate => {
            let mut encoder = flate2::write::ZlibEncoder::new(out, flate2::Compression::new(6));
            encoder.write_all(message).map_err(failed)?;
            encoder.finish().map_err(failed)?
        }
        #[cfg(feature = "zstd")]
        CompressionEncoding::Zstd => {
            zstd::bulk::compress(message, zstd::DEFAULT_COMPRESSION_LEVEL).map_err(failed)?
        }
    };
    #[allow(unreachable_code)] // With no encoding built in.
    Ok(Bytes::from(compressed))
}

/// `message` decompressed with `encoding`, as long as it is at most `limit`
/// bytes: past that, it stops and fails with `ResourceExhausted`, so a small
/// message that decompresses to a huge one (a compression bomb) costs no
/// more than `limit` bytes. A message that doesn't decompress fails with
/// `Internal`, as in grpc-go.
#[allow(unused_variables)] // With no encoding built in.
pub(crate) fn decompress(
    encoding: CompressionEncoding,
    message: &[u8],
    limit: usize,
) -> Result<Bytes, Status> {
    match encoding {
        #[cfg(feature = "gzip")]
        CompressionEncoding::Gzip => {
            read_limited(flate2::read::GzDecoder::new(message), message.len(), limit)
        }
        #[cfg(feature = "deflate")]
        CompressionEncoding::Deflate => read_limited(
            flate2::read::ZlibDecoder::new(message),
            message.len(),
            limit,
        ),
        #[cfg(feature = "zstd")]
        CompressionEncoding::Zstd => {
            let decoder = zstd::stream::read::Decoder::with_buffer(message).map_err(corrupt)?;
            read_limited(decoder, message.len(), limit)
        }
    }
}

/// Reads `decoder` to its end, up to `limit` bytes.
#[cfg(any(feature = "gzip", feature = "deflate", feature = "zstd"))]
fn read_limited(decoder: impl Read, compressed: usize, limit: usize) -> Result<Bytes, Status> {
    // Start from a guess, but never past the limit.
    let mut out = Vec::with_capacity(compressed.saturating_mul(2).min(limit));
    let cap = u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1);
    decoder.take(cap).read_to_end(&mut out).map_err(corrupt)?;
    if out.len() > limit {
        return Err(Status::resource_exhausted(format!(
            "message is over the limit of {limit} bytes once decompressed"
        )));
    }
    Ok(Bytes::from(out))
}

#[cfg(any(feature = "gzip", feature = "deflate", feature = "zstd"))]
fn corrupt(err: std::io::Error) -> Status {
    Status::internal(format!("failed to decompress the message: {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn convert_none_into_header_value() {
        let encodings = EnabledCompressionEncodings::default();
        assert!(encodings.into_accept_encoding_header_value().is_none());
    }

    #[test]
    fn identity_and_missing_encoding_are_none() {
        let enabled = EnabledCompressionEncodings::default();
        let mut headers = HeaderMap::new();
        assert_eq!(
            CompressionEncoding::from_encoding_header(&headers, enabled).unwrap(),
            None
        );
        for value in ["identity", ""] {
            headers.insert(ENCODING_HEADER, HeaderValue::from_static(value));
            assert_eq!(
                CompressionEncoding::from_encoding_header(&headers, enabled).unwrap(),
                None
            );
        }
    }

    #[test]
    fn unknown_encoding_is_unimplemented_with_accept_encoding() {
        let mut headers = HeaderMap::new();
        headers.insert(ENCODING_HEADER, HeaderValue::from_static("snappy"));
        let status =
            CompressionEncoding::from_encoding_header(&headers, Default::default()).unwrap_err();
        assert_eq!(status.code(), crate::Code::Unimplemented);
        assert_eq!(
            status.metadata().get("grpc-accept-encoding").unwrap(),
            "identity"
        );
    }

    #[test]
    #[cfg(feature = "gzip")]
    fn convert_gzip_into_header_value() {
        let encodings = EnabledCompressionEncodings {
            inner: [Some(CompressionEncoding::Gzip), None, None],
        };
        assert_eq!(
            encodings.into_accept_encoding_header_value().unwrap(),
            "gzip,identity"
        );
        let encodings = EnabledCompressionEncodings {
            inner: [None, None, Some(CompressionEncoding::Gzip)],
        };
        assert_eq!(
            encodings.into_accept_encoding_header_value().unwrap(),
            "gzip,identity"
        );
    }

    #[test]
    #[cfg(feature = "gzip")]
    fn encoding_that_is_built_in_but_not_enabled_is_refused() {
        let mut headers = HeaderMap::new();
        headers.insert(ENCODING_HEADER, HeaderValue::from_static("gzip"));
        let status =
            CompressionEncoding::from_encoding_header(&headers, Default::default()).unwrap_err();
        assert_eq!(status.code(), crate::Code::Unimplemented);
        let mut enabled = EnabledCompressionEncodings::default();
        enabled.enable(CompressionEncoding::Gzip);
        assert_eq!(
            CompressionEncoding::from_encoding_header(&headers, enabled).unwrap(),
            Some(CompressionEncoding::Gzip)
        );
        // The last value counts.
        headers.append(ENCODING_HEADER, HeaderValue::from_static("identity"));
        assert_eq!(
            CompressionEncoding::from_encoding_header(&headers, enabled).unwrap(),
            None
        );
    }

    #[test]
    #[cfg(all(feature = "gzip", feature = "zstd"))]
    fn from_accept_encoding_header_respects_enabled_encodings() {
        let mut enabled = EnabledCompressionEncodings::default();
        enabled.enable(CompressionEncoding::Zstd);
        let mut headers = HeaderMap::new();
        headers.insert(
            ACCEPT_ENCODING_HEADER,
            HeaderValue::from_static("gzip,zstd,identity"),
        );
        assert_eq!(
            CompressionEncoding::from_accept_encoding_header(&headers, enabled),
            Some(CompressionEncoding::Zstd),
        );
        headers.insert(
            ACCEPT_ENCODING_HEADER,
            HeaderValue::from_static("gzip, identity"),
        );
        assert_eq!(
            CompressionEncoding::from_accept_encoding_header(&headers, enabled),
            None,
        );
        // The peer's order wins.
        enabled.enable(CompressionEncoding::Gzip);
        headers.insert(
            ACCEPT_ENCODING_HEADER,
            HeaderValue::from_static("gzip , zstd"),
        );
        assert_eq!(
            CompressionEncoding::from_accept_encoding_header(&headers, enabled),
            Some(CompressionEncoding::Gzip),
        );
    }

    #[test]
    #[cfg(all(feature = "gzip", feature = "deflate", feature = "zstd"))]
    fn convert_compression_encodings_into_header_value() {
        let mut encodings = EnabledCompressionEncodings::default();
        encodings.enable(CompressionEncoding::Zstd);
        encodings.enable(CompressionEncoding::Deflate);
        encodings.enable(CompressionEncoding::Gzip);
        encodings.enable(CompressionEncoding::Zstd);
        assert_eq!(
            encodings.into_accept_encoding_header_value().unwrap(),
            "zstd,deflate,gzip,identity"
        );
        assert_eq!(encodings.pop(), Some(CompressionEncoding::Gzip));
        assert_eq!(
            encodings.into_accept_encoding_header_value().unwrap(),
            "zstd,deflate,identity"
        );
    }

    #[test]
    fn every_encoding_round_trips() {
        let message: Vec<u8> = (0..10_000u32).map(|i| (i % 7) as u8).collect();
        for &encoding in CompressionEncoding::ENCODINGS {
            let compressed = compress(encoding, &message).unwrap();
            assert!(compressed.len() < message.len(), "{encoding}");
            let back = decompress(encoding, &compressed, message.len()).unwrap();
            assert_eq!(back, message, "{encoding}");
            let empty = compress(encoding, b"").unwrap();
            assert!(decompress(encoding, &empty, 0).unwrap().is_empty());
        }
    }

    #[test]
    fn decompressed_size_is_limited() {
        // 16 MiB of zeros compresses to a few KiB.
        let bomb = vec![0u8; 16 << 20];
        for &encoding in CompressionEncoding::ENCODINGS {
            let compressed = compress(encoding, &bomb).unwrap();
            assert!(compressed.len() < 64 << 10, "{encoding}");
            let err = decompress(encoding, &compressed, 4 << 20).unwrap_err();
            assert_eq!(err.code(), crate::Code::ResourceExhausted, "{encoding}");
            // Exactly at the limit is fine.
            let back = decompress(encoding, &compressed, bomb.len()).unwrap();
            assert_eq!(back.len(), bomb.len());
        }
    }

    #[test]
    fn garbage_is_internal() {
        for &encoding in CompressionEncoding::ENCODINGS {
            let err = decompress(encoding, b"not compressed at all", 1024).unwrap_err();
            assert_eq!(err.code(), crate::Code::Internal, "{encoding}");
        }
    }
}

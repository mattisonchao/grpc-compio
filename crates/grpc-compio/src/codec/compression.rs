//! Per-message compression, negotiated with `grpc-encoding` and
//! `grpc-accept-encoding`.
//!
//! Every algorithm is an opt-in cargo feature named after it: `gzip`,
//! `deflate` (the zlib format) and `zstd`. Without any of them
//! [`CompressionEncoding`] is empty and every message travels as
//! `identity`.

use std::fmt;

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue};

use crate::Status;
use crate::metadata::MetadataValue;

/// Names the encoding of the messages a side sends.
pub(crate) const ENCODING_HEADER: HeaderName = HeaderName::from_static("grpc-encoding");

/// Lists the encodings a side is able to receive.
pub(crate) const ACCEPT_ENCODING_HEADER: HeaderName =
    HeaderName::from_static("grpc-accept-encoding");

/// How many encodings can be enabled at once: one per built-in algorithm.
const SLOTS: usize = 3;

/// The set of encodings a client or server is willing to use, kept in the
/// order they were enabled.
#[derive(Debug, Default, Clone, Copy)]
pub struct EnabledCompressionEncodings {
    slots: [Option<CompressionEncoding>; SLOTS],
}

impl EnabledCompressionEncodings {
    fn iter(&self) -> impl Iterator<Item = CompressionEncoding> + '_ {
        self.slots.iter().map_while(|slot| *slot)
    }

    fn len(&self) -> usize {
        self.iter().count()
    }

    /// Adds `encoding` after those already enabled. Enabling one twice has
    /// no effect.
    pub fn enable(&mut self, encoding: CompressionEncoding) {
        if self.is_enabled(encoding) {
            return;
        }
        let used = self.len();
        if let Some(slot) = self.slots.get_mut(used) {
            *slot = Some(encoding);
        }
    }

    /// Disables and returns the most recently enabled encoding.
    pub fn pop(&mut self) -> Option<CompressionEncoding> {
        let used = self.len();
        self.slots[..used].last_mut()?.take()
    }

    /// Whether `encoding` has been enabled.
    pub fn is_enabled(&self, encoding: CompressionEncoding) -> bool {
        self.iter().any(|e| e == encoding)
    }

    /// Whether nothing is enabled, so only `identity` is used.
    pub fn is_empty(&self) -> bool {
        self.slots[0].is_none()
    }

    /// The encodings of `self` the peer lists in its
    /// `grpc-accept-encoding` headers, in the peer's order.
    #[cfg(any(feature = "server", test))]
    pub(crate) fn accepted_by_peer(self, headers: &HeaderMap) -> Self {
        let mut both = EnabledCompressionEncodings::default();
        if self.is_empty() {
            return both;
        }
        for value in headers.get_all(ACCEPT_ENCODING_HEADER) {
            for name in value.as_bytes().split(|&b| b == b',') {
                if let Some(found) = CompressionEncoding::lookup(name.trim_ascii(), self) {
                    both.enable(found);
                }
            }
        }
        both
    }

    /// The encoding enabled first: the peer's first choice, for a set from
    /// [`accepted_by_peer`](Self::accepted_by_peer).
    #[cfg(any(feature = "server", test))]
    pub(crate) fn first(&self) -> Option<CompressionEncoding> {
        self.slots[0]
    }

    /// These encodings and those of `other`.
    #[cfg(feature = "client")]
    pub(crate) fn with(mut self, other: impl IntoIterator<Item = CompressionEncoding>) -> Self {
        for encoding in other {
            self.enable(encoding);
        }
        self
    }

    /// The `grpc-accept-encoding` value advertising these encodings in
    /// order, followed by `identity`; `None` when nothing is enabled.
    pub(crate) fn into_accept_encoding_header_value(self) -> Option<HeaderValue> {
        if self.is_empty() {
            return None;
        }
        let names: Vec<&str> = self
            .iter()
            .map(CompressionEncoding::as_str)
            .chain(["identity"])
            .collect();
        let value =
            HeaderValue::try_from(names.join(",")).expect("encoding names are plain ASCII tokens");
        Some(value)
    }
}

/// A compression algorithm grpc-compio can apply to messages. Each variant
/// exists only when its cargo feature is on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CompressionEncoding {
    /// gzip, as in RFC 1952. Feature `gzip`.
    #[cfg(feature = "gzip")]
    Gzip,
    /// zlib-wrapped deflate, as in RFC 1950. Feature `deflate`.
    #[cfg(feature = "deflate")]
    Deflate,
    /// Zstandard, as in RFC 8878. Feature `zstd`.
    #[cfg(feature = "zstd")]
    Zstd,
}

impl CompressionEncoding {
    /// All algorithms compiled into this build.
    pub(crate) const ENCODINGS: &'static [CompressionEncoding] = &[
        #[cfg(feature = "gzip")]
        CompressionEncoding::Gzip,
        #[cfg(feature = "deflate")]
        CompressionEncoding::Deflate,
        #[cfg(feature = "zstd")]
        CompressionEncoding::Zstd,
    ];

    /// The built-in, enabled encoding called `name`, if any.
    fn lookup(name: &[u8], enabled: EnabledCompressionEncodings) -> Option<Self> {
        Self::ENCODINGS
            .iter()
            .copied()
            .find(|e| e.as_str().as_bytes() == name && enabled.is_enabled(*e))
    }

    /// Works out how the peer compressed its messages from its
    /// `grpc-encoding` header; if the header repeats, its last value wins.
    /// `Ok(None)` stands for `identity`.
    ///
    /// An encoding we can't or won't decode is rejected with
    /// `Unimplemented`. Per the gRPC compression spec the error carries a
    /// `grpc-accept-encoding` entry telling the peer what we do accept.
    pub(crate) fn from_encoding_header(
        headers: &HeaderMap,
        enabled: EnabledCompressionEncodings,
    ) -> Result<Option<Self>, Status> {
        let name = match headers.get_all(ENCODING_HEADER).iter().next_back() {
            None => return Ok(None),
            Some(value) => value.as_bytes(),
        };
        if name.is_empty() || name == b"identity" {
            return Ok(None);
        }
        if let Some(found) = Self::lookup(name, enabled) {
            return Ok(Some(found));
        }

        let shown = String::from_utf8_lossy(name);
        let mut status = Status::unimplemented(format!(
            "messages are compressed with `{shown}`, which this side does not accept"
        ));
        let accepted = match enabled.into_accept_encoding_header_value() {
            Some(list) => MetadataValue::unchecked_from_header_value(list),
            None => MetadataValue::from_static("identity"),
        };
        status
            .metadata_mut()
            .insert("grpc-accept-encoding", accepted);
        Err(status)
    }

    /// The token used for this encoding in the gRPC headers.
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
        f.pad(self.as_str())
    }
}

/// How much to compress, as gRPC C++'s compression levels: a level picks
/// one of the algorithms usable for a call, not how hard that algorithm
/// works.
///
/// The algorithms are ranked by how small they make a message: `gzip`,
/// then `deflate`, then `zstd`. Among those usable, `Low` takes the lowest
/// ranked, `High` the highest, and `Medium` the middle one (of two, the
/// higher). `None` sends messages uncompressed, and so does every level
/// when no algorithm is usable.
///
/// A level replaces the encoding `send_compressed` chooses. See
/// [`Request::set_compression_level`](crate::Request::set_compression_level)
/// for what is usable on a client, and
/// [`Response::set_compression_level`](crate::Response::set_compression_level)
/// on a server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[non_exhaustive]
pub enum CompressionLevel {
    /// No compression. The default.
    #[default]
    None,
    /// The usable algorithm that compresses least.
    Low,
    /// The middle one of the usable algorithms.
    Medium,
    /// The usable algorithm that compresses most.
    High,
}

impl CompressionLevel {
    /// The encoding this level picks among `usable`; `None` for identity.
    #[cfg_attr(
        not(any(feature = "gzip", feature = "deflate", feature = "zstd")),
        allow(unused_variables, unused_mut)
    )]
    pub(crate) fn pick(self, usable: EnabledCompressionEncodings) -> Option<CompressionEncoding> {
        // `ENCODINGS` is in rank order.
        let mut ranked = CompressionEncoding::ENCODINGS
            .iter()
            .copied()
            .filter(|e| usable.is_enabled(*e));
        let count = ranked.clone().count();
        let index = match self {
            CompressionLevel::None => return None,
            CompressionLevel::Low => 0,
            CompressionLevel::Medium => count / 2,
            CompressionLevel::High => count.checked_sub(1)?,
        };
        ranked.nth(index)
    }
}

/// How one call compresses what it sends, in place of its side's setting.
/// Kept in a [`Request`](crate::Request)'s or a
/// [`Response`](crate::Response)'s extensions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CallCompression {
    /// This encoding, or identity.
    Encoding(Option<CompressionEncoding>),
    /// The encoding this level picks.
    Level(CompressionLevel),
}

/// A server's default compression level, in each call's extensions until
/// the call's [`Grpc`](crate::server::Grpc) takes it.
#[derive(Debug, Clone, Copy)]
#[cfg(feature = "server")]
pub(crate) struct DefaultCompressionLevel(pub(crate) CompressionLevel);

/// Lets one response message opt out of the call's compression.
///
/// See [`Response::disable_compression`](crate::Response::disable_compression).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum SingleMessageCompressionOverride {
    /// Follow the call: compress when an encoding was negotiated. The
    /// default.
    #[default]
    Inherit,
    /// Send this message uncompressed whatever was negotiated.
    Disable,
}

#[cfg(any(feature = "gzip", feature = "deflate", feature = "zstd"))]
mod algo {
    use std::io::{self, Read};

    use bytes::Bytes;

    use crate::Status;

    /// flate2's middle setting, a balance of speed and ratio.
    #[cfg(any(feature = "gzip", feature = "deflate"))]
    pub(super) fn flate_level() -> flate2::Compression {
        flate2::Compression::new(6)
    }

    /// A buffer sized for a typical compressed message.
    #[cfg(any(feature = "gzip", feature = "deflate"))]
    pub(super) fn out_buffer(input: &[u8]) -> Vec<u8> {
        Vec::with_capacity(64 + input.len() / 2)
    }

    /// Inflates everything `reader` yields, refusing to hold more than
    /// `limit` bytes: one byte past it is enough to know the message is too
    /// big, so a tiny compressed bomb can't make us allocate gigabytes.
    pub(super) fn inflate_bounded(
        reader: impl Read,
        input_len: usize,
        limit: usize,
    ) -> Result<Bytes, Status> {
        let ceiling = (limit as u64).saturating_add(1);
        let mut out = Vec::with_capacity(limit.min(input_len.saturating_mul(2)));
        reader.take(ceiling).read_to_end(&mut out).map_err(broken)?;
        if out.len() > limit {
            return Err(Status::resource_exhausted(format!(
                "decompressed message exceeds the {limit} byte limit"
            )));
        }
        Ok(out.into())
    }

    pub(super) fn broken(err: io::Error) -> Status {
        Status::internal(format!("could not decompress the message: {err}"))
    }
}

/// Compresses one whole message with `encoding`.
#[cfg_attr(
    not(any(feature = "gzip", feature = "deflate", feature = "zstd")),
    allow(unused_variables)
)]
pub(crate) fn compress(encoding: CompressionEncoding, message: &[u8]) -> Result<Bytes, Status> {
    #[cfg(any(feature = "gzip", feature = "deflate"))]
    use std::io::Write as _;
    let packed: std::io::Result<Vec<u8>> = match encoding {
        #[cfg(feature = "gzip")]
        CompressionEncoding::Gzip => {
            let mut w =
                flate2::write::GzEncoder::new(algo::out_buffer(message), algo::flate_level());
            w.write_all(message).and_then(|()| w.finish())
        }
        #[cfg(feature = "deflate")]
        CompressionEncoding::Deflate => {
            let mut w =
                flate2::write::ZlibEncoder::new(algo::out_buffer(message), algo::flate_level());
            w.write_all(message).and_then(|()| w.finish())
        }
        #[cfg(feature = "zstd")]
        CompressionEncoding::Zstd => zstd::bulk::compress(message, zstd::DEFAULT_COMPRESSION_LEVEL),
    };
    #[allow(unreachable_code)]
    packed
        .map(Bytes::from)
        .map_err(|err| Status::internal(format!("could not compress the message: {err}")))
}

/// Decompresses one whole message with `encoding`.
///
/// Output larger than `limit` bytes fails with `ResourceExhausted`, and
/// decompression stops as soon as the limit is passed. Input that is not
/// valid for the encoding fails with `Internal`.
#[cfg_attr(
    not(any(feature = "gzip", feature = "deflate", feature = "zstd")),
    allow(unused_variables)
)]
pub(crate) fn decompress(
    encoding: CompressionEncoding,
    message: &[u8],
    limit: usize,
) -> Result<Bytes, Status> {
    let len = message.len();
    match encoding {
        #[cfg(feature = "gzip")]
        CompressionEncoding::Gzip => {
            algo::inflate_bounded(flate2::read::GzDecoder::new(message), len, limit)
        }
        #[cfg(feature = "deflate")]
        CompressionEncoding::Deflate => {
            algo::inflate_bounded(flate2::read::ZlibDecoder::new(message), len, limit)
        }
        #[cfg(feature = "zstd")]
        CompressionEncoding::Zstd => {
            let reader = zstd::stream::read::Decoder::with_buffer(message).map_err(algo::broken)?;
            algo::inflate_bounded(reader, len, limit)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Code;

    fn headers(name: &HeaderName, values: &[&'static str]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for v in values {
            map.append(name, HeaderValue::from_static(v));
        }
        map
    }

    fn enabled(encodings: &[CompressionEncoding]) -> EnabledCompressionEncodings {
        let mut set = EnabledCompressionEncodings::default();
        for &e in encodings {
            set.enable(e);
        }
        set
    }

    fn all_enabled() -> EnabledCompressionEncodings {
        enabled(CompressionEncoding::ENCODINGS)
    }

    #[test]
    fn nothing_enabled_means_identity_only() {
        let none = EnabledCompressionEncodings::default();
        assert!(none.is_empty());
        assert!(none.into_accept_encoding_header_value().is_none());
        let offer = headers(&ACCEPT_ENCODING_HEADER, &["gzip,zstd,deflate"]);
        assert!(none.accepted_by_peer(&offer).first().is_none());
    }

    #[test]
    fn identity_empty_or_absent_encoding_is_plain() {
        let set = all_enabled();
        for sent in [&[][..], &["identity"], &[""], &["gzip", "identity"]] {
            let map = headers(&ENCODING_HEADER, sent);
            assert_eq!(
                CompressionEncoding::from_encoding_header(&map, set).unwrap(),
                None,
                "{sent:?}"
            );
        }
    }

    #[test]
    fn unsupported_encoding_reports_what_is_accepted() {
        let map = headers(&ENCODING_HEADER, &["snappy"]);
        let err = CompressionEncoding::from_encoding_header(&map, all_enabled()).unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        assert!(err.message().contains("snappy"), "{}", err.message());
        let accepted = err.metadata().get("grpc-accept-encoding").unwrap();
        let accepted = accepted.to_str().unwrap();
        assert!(accepted.ends_with("identity"), "{accepted}");
        for e in CompressionEncoding::ENCODINGS {
            assert!(accepted.contains(e.as_str()));
        }

        let err =
            CompressionEncoding::from_encoding_header(&map, EnabledCompressionEncodings::default())
                .unwrap_err();
        assert_eq!(
            err.metadata().get("grpc-accept-encoding").unwrap(),
            "identity"
        );
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn built_in_yet_disabled_is_refused() {
        let map = headers(&ENCODING_HEADER, &["gzip"]);
        let off = EnabledCompressionEncodings::default();
        let err = CompressionEncoding::from_encoding_header(&map, off).unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);

        let mut on = off;
        on.enable(CompressionEncoding::Gzip);
        assert_eq!(
            CompressionEncoding::from_encoding_header(&map, on).unwrap(),
            Some(CompressionEncoding::Gzip)
        );
        assert_eq!(CompressionEncoding::Gzip.to_string(), "gzip");
        assert_eq!(CompressionEncoding::Gzip.into_header_value(), "gzip");
    }

    #[cfg(all(feature = "gzip", feature = "deflate", feature = "zstd"))]
    #[test]
    fn enable_and_pop_keep_order() {
        use CompressionEncoding::*;
        let mut set = EnabledCompressionEncodings::default();
        set.enable(Zstd);
        set.enable(Gzip);
        set.enable(Zstd);
        assert_eq!(
            set.into_accept_encoding_header_value().unwrap(),
            "zstd,gzip,identity"
        );
        set.enable(Deflate);
        assert!(set.is_enabled(Deflate));
        assert_eq!(set.pop(), Some(Deflate));
        assert_eq!(set.pop(), Some(Gzip));
        assert!(!set.is_enabled(Gzip));
        assert_eq!(set.pop(), Some(Zstd));
        assert_eq!(set.pop(), None);
        assert!(set.is_empty());
    }

    #[cfg(all(feature = "gzip", feature = "zstd"))]
    #[test]
    fn peer_preference_decides_among_enabled() {
        use CompressionEncoding::*;
        let mut set = EnabledCompressionEncodings::default();
        set.enable(Gzip);
        set.enable(Zstd);

        let pick = |values: &[&'static str], set| {
            EnabledCompressionEncodings::accepted_by_peer(
                set,
                &headers(&ACCEPT_ENCODING_HEADER, values),
            )
            .first()
        };
        assert_eq!(pick(&["br, zstd ,gzip"], set), Some(Zstd));
        assert_eq!(pick(&["identity", "gzip"], set), Some(Gzip));
        assert_eq!(pick(&["br,identity"], set), None);
        assert_eq!(pick(&[], set), None);

        let mut gzip_only = EnabledCompressionEncodings::default();
        gzip_only.enable(Gzip);
        assert_eq!(pick(&["zstd,gzip"], gzip_only), Some(Gzip));
    }

    #[test]
    fn level_none_or_nothing_usable_is_identity() {
        use CompressionLevel::*;
        assert_eq!(CompressionLevel::default(), None);
        assert!(None < Low && Low < Medium && Medium < High);
        let nothing = EnabledCompressionEncodings::default();
        for level in [None, Low, Medium, High] {
            assert_eq!(level.pick(nothing), Option::None, "{level:?}");
        }
        assert_eq!(None.pick(all_enabled()), Option::None);
    }

    #[cfg(all(feature = "gzip", feature = "deflate", feature = "zstd"))]
    #[test]
    fn levels_pick_by_rank_among_usable() {
        use CompressionEncoding::*;
        use CompressionLevel::{High, Low, Medium};
        let set = |encodings: &[CompressionEncoding]| enabled(encodings);
        // Enabled order doesn't matter, only rank.
        let three = set(&[Zstd, Gzip, Deflate]);
        assert_eq!(Low.pick(three), Some(Gzip));
        assert_eq!(Medium.pick(three), Some(Deflate));
        assert_eq!(High.pick(three), Some(Zstd));
        let two = set(&[Zstd, Gzip]);
        assert_eq!(Low.pick(two), Some(Gzip));
        assert_eq!(Medium.pick(two), Some(Zstd));
        assert_eq!(High.pick(two), Some(Zstd));
        let one = set(&[Deflate]);
        for level in [Low, Medium, High] {
            assert_eq!(level.pick(one), Some(Deflate));
        }
    }

    #[cfg(all(feature = "gzip", feature = "zstd"))]
    #[test]
    fn accepted_by_peer_keeps_the_peer_order() {
        use CompressionEncoding::*;
        let ours = enabled(&[Gzip, Zstd]);
        let offer = headers(&ACCEPT_ENCODING_HEADER, &["br,zstd", "identity, gzip,zstd"]);
        let both = ours.accepted_by_peer(&offer);
        assert_eq!(
            both.into_accept_encoding_header_value().unwrap(),
            "zstd,gzip,identity"
        );
        assert_eq!(both.first(), Some(Zstd));
        let none = EnabledCompressionEncodings::default().accepted_by_peer(&offer);
        assert!(none.is_empty() && none.first().is_none());
    }

    #[test]
    fn compressed_messages_come_back_intact() {
        let text = b"the quick brown fox ".repeat(200);
        for &e in CompressionEncoding::ENCODINGS {
            let packed = compress(e, &text).unwrap();
            assert!(packed.len() < text.len(), "{e}");
            assert_eq!(decompress(e, &packed, text.len()).unwrap(), text[..], "{e}");
            assert_eq!(
                decompress(e, &compress(e, b"").unwrap(), 0).unwrap(),
                b""[..]
            );
        }
    }

    #[test]
    fn output_over_the_limit_is_resource_exhausted() {
        let zeros = vec![0u8; 1 << 20];
        for &e in CompressionEncoding::ENCODINGS {
            let packed = compress(e, &zeros).unwrap();
            let err = decompress(e, &packed, zeros.len() - 1).unwrap_err();
            assert_eq!(err.code(), Code::ResourceExhausted, "{e}");
            assert!(decompress(e, &packed, zeros.len()).is_ok());
        }
    }

    #[test]
    fn corrupt_input_is_internal() {
        for &e in CompressionEncoding::ENCODINGS {
            let err = decompress(e, b"\x13\x37 definitely not compressed", 1024).unwrap_err();
            assert_eq!(err.code(), Code::Internal, "{e}");
        }
    }
}

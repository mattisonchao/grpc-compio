//! One call's bodies between grpc-web and gRPC.
//!
//! grpc-web keeps gRPC's message framing, and sends the trailers as one
//! more frame at the end of the body: flag `0x80`, a 4-byte length, then
//! the trailer fields as HTTP/1 header lines. grpc-web-text is the same
//! bytes in base64, which may come as several padded pieces one after
//! another.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::{BufMut, Bytes, BytesMut};
use grpc_compio::Status;
use grpc_compio::server::BodyTranslator;
use http::HeaderMap;
use http::header::{CONTENT_LENGTH, CONTENT_TYPE, VARY};

use crate::content_type::{Encoding, WebContentType};

/// The flag of the trailers frame.
const TRAILERS_FLAG: u8 = 0x80;

/// Translates a grpc-web call's bodies.
pub(crate) struct WebTranslator {
    content_type: WebContentType,
    /// A grpc-web-text request's base64 not yet decoded: less than one
    /// 4-character group.
    leftover: Vec<u8>,
    /// What the response gets for CORS, if the request came from an allowed
    /// origin.
    cors: HeaderMap,
}

impl WebTranslator {
    pub(crate) fn new(content_type: WebContentType, cors: HeaderMap) -> Self {
        WebTranslator {
            content_type,
            leftover: Vec::new(),
            cors,
        }
    }

    fn encode(&self, bytes: Bytes) -> Bytes {
        match self.content_type.encoding {
            Encoding::Binary => bytes,
            Encoding::Text => Bytes::from(STANDARD.encode(&bytes)),
        }
    }
}

/// Decodes complete 4-character groups of `input` (whitespace skipped) and
/// keeps the rest in `leftover`. A padded group ends a piece; the next
/// group starts a new one.
fn decode_text(leftover: &mut Vec<u8>, input: &[u8]) -> Result<Bytes, Status> {
    leftover.extend(input.iter().filter(|b| !b.is_ascii_whitespace()));
    let whole = leftover.len() / 4 * 4;
    let mut out = BytesMut::with_capacity(whole / 4 * 3);
    let mut start = 0;
    for end in (4..=whole).step_by(4) {
        if leftover[end - 1] == b'=' || end == whole {
            let piece = STANDARD.decode(&leftover[start..end]).map_err(|error| {
                Status::internal(format!("invalid grpc-web-text body: {error}"))
            })?;
            out.put_slice(&piece);
            start = end;
        }
    }
    leftover.drain(..whole);
    Ok(out.freeze())
}

/// The trailers frame for `trailers`: names in lower case, as HTTP/1 lines.
fn trailers_frame(trailers: &HeaderMap) -> Bytes {
    let mut block = BytesMut::new();
    for (name, value) in trailers {
        block.put_slice(name.as_str().as_bytes());
        block.put_slice(b": ");
        block.put_slice(value.as_bytes());
        block.put_slice(b"\r\n");
    }
    let mut frame = BytesMut::with_capacity(5 + block.len());
    frame.put_u8(TRAILERS_FLAG);
    // Trailers are far smaller than 4 GiB: the server caps them.
    frame.put_u32(u32::try_from(block.len()).unwrap_or(u32::MAX));
    frame.put_slice(&block);
    frame.freeze()
}

impl BodyTranslator for WebTranslator {
    fn request_data(&mut self, data: Bytes) -> Result<Bytes, Status> {
        match self.content_type.encoding {
            Encoding::Binary => Ok(data),
            Encoding::Text => decode_text(&mut self.leftover, &data),
        }
    }

    fn request_end(&mut self) -> Result<(), Status> {
        if self.leftover.is_empty() {
            Ok(())
        } else {
            Err(Status::internal(
                "invalid grpc-web-text body: it ends inside a base64 group",
            ))
        }
    }

    fn response_head(&mut self, head: &mut http::response::Parts, _end: bool) {
        // A Trailers-Only answer keeps its status in the headers, as
        // grpc-web has it.
        head.headers.insert(CONTENT_TYPE, self.content_type.web());
        head.headers.remove(CONTENT_LENGTH);
        for (name, value) in &self.cors {
            if name == VARY {
                head.headers.append(name, value.clone());
            } else {
                head.headers.insert(name, value.clone());
            }
        }
    }

    fn response_data(&mut self, data: Bytes) -> Bytes {
        self.encode(data)
    }

    fn response_trailers(&mut self, trailers: HeaderMap) -> Bytes {
        self.encode(trailers_frame(&trailers))
    }
}

#[cfg(test)]
mod tests;

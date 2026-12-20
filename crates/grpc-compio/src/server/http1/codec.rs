//! HTTP/1.1 messages, sans I/O: request heads and bodies in, response
//! heads and bodies out (RFC 9112).

use bytes::{Buf, BufMut, Bytes, BytesMut};
use http::header::{CONNECTION, CONTENT_LENGTH, HOST, TRANSFER_ENCODING};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Response, StatusCode, Uri, Version};

/// The most header fields a request head may have.
const MAX_HEADERS: usize = 128;

/// The longest chunk-size line (with extensions) taken.
const MAX_CHUNK_LINE: usize = 1024;

/// Why a request can't be read: the connection gets this status and closes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ParseError {
    #[error("malformed request head")]
    Head,
    #[error("request head over {0} bytes")]
    HeadTooBig(usize),
    #[error("more than {MAX_HEADERS} header fields")]
    TooManyHeaders,
    #[error("unsupported HTTP version")]
    Version,
    #[error("unsupported transfer-encoding")]
    TransferEncoding,
    #[error("malformed content-length")]
    ContentLength,
    #[error("malformed chunked body")]
    Chunk,
}

impl ParseError {
    /// The HTTP status the client gets for it.
    pub(crate) fn http_status(&self) -> StatusCode {
        match self {
            ParseError::HeadTooBig(_) | ParseError::TooManyHeaders => {
                StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE
            }
            ParseError::Version => StatusCode::HTTP_VERSION_NOT_SUPPORTED,
            ParseError::TransferEncoding => StatusCode::NOT_IMPLEMENTED,
            ParseError::Head | ParseError::ContentLength | ParseError::Chunk => {
                StatusCode::BAD_REQUEST
            }
        }
    }
}

/// A request head that was read.
#[derive(Debug)]
pub(crate) struct RequestHead {
    pub(crate) parts: http::request::Parts,
    /// How its body is framed.
    pub(crate) body: BodyDecoder,
    /// Whether the connection may serve another request after this one.
    pub(crate) keep_alive: bool,
}

/// Reads a request head from the start of `buf`, taking it out when whole.
/// `Ok(None)` until the whole head has arrived; `limit` caps its size.
pub(crate) fn parse_head(
    buf: &mut BytesMut,
    limit: usize,
) -> Result<Option<RequestHead>, ParseError> {
    let mut fields = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut request = httparse::Request::new(&mut fields);
    let len = match request.parse(buf) {
        Ok(httparse::Status::Complete(len)) => len,
        Ok(httparse::Status::Partial) if buf.len() > limit => {
            return Err(ParseError::HeadTooBig(limit));
        }
        Ok(httparse::Status::Partial) => return Ok(None),
        Err(httparse::Error::TooManyHeaders) => return Err(ParseError::TooManyHeaders),
        Err(httparse::Error::Version) => return Err(ParseError::Version),
        Err(_) => return Err(ParseError::Head),
    };
    if len > limit {
        return Err(ParseError::HeadTooBig(limit));
    }
    // httparse reads only HTTP/1.0 and HTTP/1.1 (minor version 0 or 1).
    let version = if request.version == Some(0) {
        Version::HTTP_10
    } else {
        Version::HTTP_11
    };
    let method = request
        .method
        .and_then(|method| Method::from_bytes(method.as_bytes()).ok())
        .ok_or(ParseError::Head)?;
    let mut headers = HeaderMap::with_capacity(request.headers.len());
    for field in request.headers.iter() {
        let name = HeaderName::from_bytes(field.name.as_bytes()).map_err(|_| ParseError::Head)?;
        let value = HeaderValue::from_bytes(field.value).map_err(|_| ParseError::Head)?;
        headers.append(name, value);
    }
    let uri = request_uri(request.path.ok_or(ParseError::Head)?, &headers)?;
    let body = BodyDecoder::for_request(&headers)?;
    let keep_alive = keep_alive(version, &headers);
    buf.advance(len);
    let (mut parts, ()) = http::Request::new(()).into_parts();
    parts.method = method;
    parts.uri = uri;
    parts.version = version;
    parts.headers = headers;
    Ok(Some(RequestHead {
        parts,
        body,
        keep_alive,
    }))
}

/// The request's URI: its target, with the authority of `host` when the
/// target is only a path (the origin form, as clients send).
fn request_uri(target: &str, headers: &HeaderMap) -> Result<Uri, ParseError> {
    let uri: Uri = target.parse().map_err(|_| ParseError::Head)?;
    if uri.authority().is_some() || !target.starts_with('/') {
        return Ok(uri);
    }
    let Some(host) = headers.get(HOST).and_then(|host| host.to_str().ok()) else {
        return Ok(uri);
    };
    let path = uri.path_and_query().map_or("/", |path| path.as_str());
    Uri::builder()
        .scheme("http")
        .authority(host)
        .path_and_query(path)
        .build()
        .map_err(|_| ParseError::Head)
}

/// Whether `token` is one of the comma-separated tokens of the `name`
/// headers, ignoring case.
fn has_token(headers: &HeaderMap, name: &HeaderName, token: &str) -> bool {
    headers
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|item| item.trim().eq_ignore_ascii_case(token))
}

/// HTTP/1.1 keeps the connection unless the client says `close`; HTTP/1.0
/// closes it unless the client says `keep-alive`.
fn keep_alive(version: Version, headers: &HeaderMap) -> bool {
    if version == Version::HTTP_10 {
        has_token(headers, &CONNECTION, "keep-alive")
    } else {
        !has_token(headers, &CONNECTION, "close")
    }
}

/// Reads one request body, sans I/O: framed by its length or chunked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BodyDecoder {
    /// This many bytes are still to come.
    Length(u64),
    /// Chunked, in this state.
    Chunked(Chunked),
}

/// Where a chunked body is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Chunked {
    /// Before a chunk-size line.
    Size,
    /// Inside a chunk with this many bytes left.
    Data(u64),
    /// After a chunk's data: its CRLF.
    DataEnd,
    /// In the trailer section, after the last chunk.
    Trailers,
    /// Done.
    Done,
}

/// What [`BodyDecoder::decode`] found.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Decoded {
    /// A piece of the body.
    Data(Bytes),
    /// More bytes are needed.
    NeedMore,
    /// The body is complete.
    End,
}

impl BodyDecoder {
    /// The framing a request's headers give its body (RFC 9112 §6.3): no
    /// framing means no body.
    fn for_request(headers: &HeaderMap) -> Result<Self, ParseError> {
        if headers.contains_key(TRANSFER_ENCODING) {
            // Only plain `chunked` is taken; with content-length too, the
            // request is refused, as it may be smuggling.
            let mut codings = headers.get_all(TRANSFER_ENCODING).iter();
            let only_chunked = codings
                .next()
                .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"chunked"))
                && codings.next().is_none();
            if !only_chunked {
                return Err(ParseError::TransferEncoding);
            }
            if headers.contains_key(CONTENT_LENGTH) {
                return Err(ParseError::ContentLength);
            }
            return Ok(BodyDecoder::Chunked(Chunked::Size));
        }
        let mut lengths = headers.get_all(CONTENT_LENGTH).iter();
        let Some(first) = lengths.next() else {
            return Ok(BodyDecoder::Length(0));
        };
        let length = parse_length(first.as_bytes())?;
        // Repeated lengths must agree.
        for other in lengths {
            if parse_length(other.as_bytes())? != length {
                return Err(ParseError::ContentLength);
            }
        }
        Ok(BodyDecoder::Length(length))
    }

    /// Whether the body is complete.
    pub(crate) fn is_done(&self) -> bool {
        matches!(
            self,
            BodyDecoder::Length(0) | BodyDecoder::Chunked(Chunked::Done)
        )
    }

    /// Takes what it can of the body from the start of `buf`.
    pub(crate) fn decode(&mut self, buf: &mut BytesMut) -> Result<Decoded, ParseError> {
        match self {
            BodyDecoder::Length(0) => Ok(Decoded::End),
            BodyDecoder::Length(left) => {
                if buf.is_empty() {
                    return Ok(Decoded::NeedMore);
                }
                let n = usize::try_from(*left).unwrap_or(usize::MAX).min(buf.len());
                *left -= n as u64;
                Ok(Decoded::Data(buf.split_to(n).freeze()))
            }
            BodyDecoder::Chunked(state) => decode_chunked(state, buf),
        }
    }
}

fn parse_length(value: &[u8]) -> Result<u64, ParseError> {
    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
        return Err(ParseError::ContentLength);
    }
    std::str::from_utf8(value)
        .ok()
        .and_then(|value| value.parse().ok())
        .ok_or(ParseError::ContentLength)
}

/// The end of the line at the start of `buf` (the index of its CRLF), or
/// `None` until it has arrived.
fn line_end(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|pair| pair == b"\r\n")
}

fn decode_chunked(state: &mut Chunked, buf: &mut BytesMut) -> Result<Decoded, ParseError> {
    loop {
        match *state {
            Chunked::Size => {
                let Some(end) = line_end(buf) else {
                    if buf.len() > MAX_CHUNK_LINE {
                        return Err(ParseError::Chunk);
                    }
                    return Ok(Decoded::NeedMore);
                };
                let line = buf.split_to(end + 2);
                // Extensions after `;` are ignored.
                let size = line[..end].split(|&b| b == b';').next().unwrap_or_default();
                let size = std::str::from_utf8(size)
                    .ok()
                    .map(str::trim)
                    .filter(|size| !size.is_empty() && size.len() <= 16)
                    .and_then(|size| u64::from_str_radix(size, 16).ok())
                    .ok_or(ParseError::Chunk)?;
                *state = if size == 0 {
                    Chunked::Trailers
                } else {
                    Chunked::Data(size)
                };
            }
            Chunked::Data(left) => {
                if buf.is_empty() {
                    return Ok(Decoded::NeedMore);
                }
                let n = usize::try_from(left).unwrap_or(usize::MAX).min(buf.len());
                *state = if n as u64 == left {
                    Chunked::DataEnd
                } else {
                    Chunked::Data(left - n as u64)
                };
                return Ok(Decoded::Data(buf.split_to(n).freeze()));
            }
            Chunked::DataEnd => {
                if buf.len() < 2 {
                    return Ok(Decoded::NeedMore);
                }
                if &buf[..2] != b"\r\n" {
                    return Err(ParseError::Chunk);
                }
                buf.advance(2);
                *state = Chunked::Size;
            }
            Chunked::Trailers => {
                // Trailer fields are read and dropped, up to the empty line.
                let Some(end) = line_end(buf) else {
                    if buf.len() > MAX_CHUNK_LINE {
                        return Err(ParseError::Chunk);
                    }
                    return Ok(Decoded::NeedMore);
                };
                buf.advance(end + 2);
                if end == 0 {
                    *state = Chunked::Done;
                }
            }
            Chunked::Done => return Ok(Decoded::End),
        }
    }
}

/// How a response body is framed on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Framing {
    /// Chunked (HTTP/1.1).
    Chunked,
    /// Until the connection closes (HTTP/1.0).
    UntilClose,
    /// No body: the head is the whole response.
    Empty,
}

/// Writes a response head. `close` adds `connection: close`.
pub(crate) fn encode_head(head: &Response<()>, framing: Framing, close: bool, out: &mut BytesMut) {
    let status = head.status();
    out.put_slice(b"HTTP/1.1 ");
    out.put_slice(status.as_str().as_bytes());
    out.put_u8(b' ');
    out.put_slice(status.canonical_reason().unwrap_or("").as_bytes());
    out.put_slice(b"\r\n");
    for (name, value) in head.headers() {
        // Framing is this codec's to say.
        if name == CONTENT_LENGTH || name == TRANSFER_ENCODING || name == CONNECTION {
            continue;
        }
        put_field(out, name.as_str(), value.as_bytes());
    }
    match framing {
        Framing::Chunked => put_field(out, "transfer-encoding", b"chunked"),
        Framing::Empty => put_field(out, "content-length", b"0"),
        Framing::UntilClose => {}
    }
    if close {
        put_field(out, "connection", b"close");
    }
    out.put_slice(b"\r\n");
}

fn put_field(out: &mut BytesMut, name: &str, value: &[u8]) {
    out.put_slice(name.as_bytes());
    out.put_slice(b": ");
    out.put_slice(value);
    out.put_slice(b"\r\n");
}

/// The size line of a chunk of `len` bytes; the data and [`CRLF`] follow.
pub(crate) fn chunk_size_line(len: usize) -> Bytes {
    Bytes::from(format!("{len:x}\r\n"))
}

/// Ends a chunk's data.
pub(crate) const CRLF: &[u8] = b"\r\n";

/// The last chunk, with `trailers` as its trailer section.
pub(crate) fn last_chunk(trailers: &HeaderMap) -> Bytes {
    let mut out = BytesMut::from(&b"0\r\n"[..]);
    for (name, value) in trailers {
        put_field(&mut out, name.as_str(), value.as_bytes());
    }
    out.put_slice(b"\r\n");
    out.freeze()
}

#[cfg(test)]
mod tests;

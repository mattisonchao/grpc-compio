//! Checking the head of a request before its call runs.
//!
//! A request can be wrong in several ways at once; the server answers for
//! the first fault in a fixed order, the order in which grpc-go's server
//! (1.85) turns out to answer them, so that both give a client the same
//! HTTP status and gRPC code:
//!
//! 1. more than one `host` header,
//! 2. no gRPC content type,
//! 3. a malformed `grpc-timeout`, or a `-bin` header that isn't base64,
//! 4. neither `:authority` nor `host`,
//! 5. a method other than POST,
//! 6. a timeout of zero (the deadline has passed before the call starts).
//!
//! Headers HTTP/2 forbids never get here: h2 resets those streams. The
//! method path and `grpc-encoding` are the service's to judge.

use std::time::Duration;

use bytes::{BufMut, BytesMut};
use http::header::{CONTENT_TYPE, HOST};
use http::{HeaderName, HeaderValue, Method, StatusCode, request};

use crate::timeout::decode_timeout;
use crate::{Code, Status};

#[cfg(test)]
mod tests;

const GRPC_TIMEOUT: HeaderName = HeaderName::from_static("grpc-timeout");

/// The base content type of gRPC.
const APPLICATION_GRPC: &[u8] = b"application/grpc";

/// A head that passed: what it says of the call.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Start {
    /// The response's content type: `application/grpc`, plus the request's
    /// subtype when it named one.
    pub(crate) content_type: HeaderValue,
    /// The `grpc-timeout` the client sent, if any.
    pub(crate) timeout: Option<Duration>,
}

/// A head that failed: the trailers-only answer it gets.
#[derive(Debug)]
pub(crate) struct Refusal {
    pub(crate) http_status: StatusCode,
    pub(crate) content_type: HeaderValue,
    pub(crate) status: Status,
}

/// What is wrong with a head, in the order the checks run.
#[derive(Debug, thiserror::Error)]
enum Fault {
    #[error("{0} host headers, where one at most is allowed")]
    ManyHosts(usize),
    #[error("no content-type")]
    NoContentType,
    #[error("content-type {0:?} is not gRPC's")]
    NotGrpc(HeaderValue),
    #[error("malformed grpc-timeout {0:?}")]
    BadTimeout(HeaderValue),
    #[error("malformed base64 in header {0}")]
    BadBinary(HeaderName),
    #[error("no :authority and no host header")]
    NoAuthority,
    #[error("method {0} where gRPC takes POST")]
    NotPost(Method),
    #[error("deadline exceeded before the call started")]
    Expired,
}

impl Fault {
    fn http_status(&self) -> StatusCode {
        match self {
            Fault::NoContentType | Fault::NotGrpc(_) => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Fault::NotPost(_) => StatusCode::METHOD_NOT_ALLOWED,
            // The deadline is a gRPC matter: HTTP-wise the request was fine.
            Fault::Expired => StatusCode::OK,
            Fault::ManyHosts(_)
            | Fault::BadTimeout(_)
            | Fault::BadBinary(_)
            | Fault::NoAuthority => StatusCode::BAD_REQUEST,
        }
    }

    fn code(&self) -> Code {
        match self {
            Fault::NoContentType | Fault::NotGrpc(_) => Code::InvalidArgument,
            Fault::Expired => Code::DeadlineExceeded,
            _ => Code::Internal,
        }
    }
}

/// Checks the head of a request; see the module docs for the order.
pub(crate) fn check(head: &request::Parts) -> Result<Start, Refusal> {
    // With several gRPC content types, the last one counts.
    let subtype = head
        .headers
        .get_all(CONTENT_TYPE)
        .iter()
        .filter_map(|value| content_subtype(value.as_bytes()))
        .next_back();
    let content_type = response_content_type(subtype.unwrap_or(b""));
    match find_fault(head, subtype.is_some()) {
        Ok(timeout) => Ok(Start {
            content_type,
            timeout,
        }),
        Err(fault) => Err(Refusal {
            http_status: fault.http_status(),
            status: Status::new(fault.code(), fault.to_string()),
            content_type,
        }),
    }
}

/// The first fault of `head`, or its timeout when it has none.
fn find_fault(head: &request::Parts, is_grpc: bool) -> Result<Option<Duration>, Fault> {
    let headers = &head.headers;
    let hosts = headers.get_all(HOST).iter().count();
    if hosts > 1 {
        return Err(Fault::ManyHosts(hosts));
    }
    if !is_grpc {
        return Err(match headers.get(CONTENT_TYPE) {
            None => Fault::NoContentType,
            Some(value) => Fault::NotGrpc(value.clone()),
        });
    }
    // Every value is read, the last good one sets the timeout, and a bad
    // one anywhere is a fault; so is a bad binary header, which wins.
    let mut timeout = None;
    let mut fault = None;
    for value in headers.get_all(GRPC_TIMEOUT) {
        match decode_timeout(value.as_bytes()) {
            Some(read) => timeout = Some(read),
            None => fault = Some(Fault::BadTimeout(value.clone())),
        }
    }
    let bad_binary = headers.iter().find(|(name, value)| {
        name.as_str().ends_with("-bin") && !is_valid_bin_value(value.as_bytes())
    });
    if let Some((name, _)) = bad_binary {
        fault = Some(Fault::BadBinary(name.clone()));
    }
    if let Some(fault) = fault {
        return Err(fault);
    }
    if hosts == 0 && head.uri.authority().is_none() {
        return Err(Fault::NoAuthority);
    }
    if head.method != Method::POST {
        return Err(Fault::NotPost(head.method.clone()));
    }
    if timeout.is_some_and(|t| t.is_zero()) {
        return Err(Fault::Expired);
    }
    Ok(timeout)
}

/// `application/grpc`, with `+subtype` when there is one.
fn response_content_type(subtype: &[u8]) -> HeaderValue {
    if subtype.is_empty() {
        return HeaderValue::from_static("application/grpc");
    }
    let mut value = BytesMut::with_capacity(APPLICATION_GRPC.len() + 1 + subtype.len());
    value.put_slice(APPLICATION_GRPC);
    value.put_u8(b'+');
    value.put_slice(subtype);
    // Every byte came from header values, which allow them all.
    HeaderValue::from_maybe_shared(value.freeze()).expect("bytes taken from a header value")
}

/// The subtype of a gRPC content type: what follows `application/grpc+`
/// or `application/grpc;`, or nothing for plain `application/grpc`.
/// `None` when the content type isn't gRPC's (the match is exact and
/// case-sensitive).
pub(crate) fn content_subtype(content_type: &[u8]) -> Option<&[u8]> {
    let rest = content_type.strip_prefix(APPLICATION_GRPC)?;
    match rest.split_first() {
        None => Some(b""),
        Some((b'+' | b';', subtype)) => Some(subtype),
        Some(_) => None,
    }
}

/// Whether `value` decodes as the value of a `-bin` header: standard
/// base64 (`+` and `/`), padded with `=` when its length is a multiple of
/// four and unpadded otherwise. Unused bits in the last character are not
/// checked.
pub(crate) fn is_valid_bin_value(value: &[u8]) -> bool {
    let alphabet = |b: &u8| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/');
    let data = match value.len() % 4 {
        // One character left over holds fewer than eight bits.
        1 => return false,
        0 => value
            .strip_suffix(b"==")
            .or_else(|| value.strip_suffix(b"="))
            .unwrap_or(value),
        _ => value,
    };
    data.iter().all(alphabet)
}

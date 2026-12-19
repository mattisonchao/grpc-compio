// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Adapted from Oxia crates/oxia-common/src/rpc/grpc_server/head.rs and grpc.rs
// (at f07ffb00) for grpc-compio.

//! The checks that grpc-go 1.85's server makes of the head of a request
//! before it runs the call, in its order, so that a request with several
//! faults gets the same answer.

use std::time::Duration;

use bytes::BytesMut;
use http::header::{CONTENT_TYPE, HOST};
use http::{HeaderName, HeaderValue, Method, StatusCode, request};

use crate::timeout::decode_timeout;
use crate::{Code, Status};

#[cfg(test)]
mod tests;

const GRPC_TIMEOUT: HeaderName = HeaderName::from_static("grpc-timeout");
const GRPC_ENCODING: HeaderName = HeaderName::from_static("grpc-encoding");

/// What the head of a request says of the call that it starts.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Start {
    /// The content type of the response, which echoes the subtype of the
    /// request's, as grpc-go's does.
    pub(crate) content_type: HeaderValue,
    /// The time that the call is given, from its `grpc-timeout`.
    pub(crate) timeout: Option<Duration>,
}

/// The answer to a request whose head ends the call before it runs.
#[derive(Debug)]
pub(crate) struct Refusal {
    pub(crate) http_status: StatusCode,
    pub(crate) content_type: HeaderValue,
    pub(crate) status: Status,
}

/// Checks the head of a request as grpc-go 1.85's server does: what it
/// refuses gets the same HTTP status and the same code.
///
/// h2 has reset the stream already, with `PROTOCOL_ERROR`, for a header that
/// HTTP/2 forbids, as grpc-go does for `connection`. The method that the call
/// names is the service's to check. grpc-go checks it before the encoding,
/// but both fail with `Unimplemented`, before any message, so a client can't
/// tell the order.
pub(crate) fn check(head: &request::Parts) -> Result<Start, Refusal> {
    let headers = &head.headers;
    // Any content type of gRPC's makes the request one, and the last such
    // gives its subtype.
    let subtype = headers
        .get_all(CONTENT_TYPE)
        .iter()
        .filter_map(|value| content_subtype(value.as_bytes()))
        .next_back();
    let content_type = response_content_type(subtype.unwrap_or_default());
    let refuse = |http_status, code, message: String| Refusal {
        http_status,
        content_type: content_type.clone(),
        status: Status::new(code, message),
    };

    let hosts = headers.get_all(HOST).iter().count();
    if hosts > 1 {
        let message = format!("{hosts} host headers, where one at most is allowed");
        return Err(refuse(StatusCode::BAD_REQUEST, Code::Internal, message));
    }
    if subtype.is_none() {
        let message = match headers.get(CONTENT_TYPE) {
            Some(value) => format!("content-type {value:?} is not gRPC's"),
            None => "no content-type".to_owned(),
        };
        return Err(refuse(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Code::InvalidArgument,
            message,
        ));
    }
    // Any malformed value is an error, and the last value gives the timeout
    let mut timeout = None;
    let mut malformed = None;
    for value in headers.get_all(GRPC_TIMEOUT) {
        match decode_timeout(value.as_bytes()) {
            Some(decoded) => timeout = Some(decoded),
            None => malformed = Some(format!("malformed grpc-timeout {value:?}")),
        }
    }
    let bad_bin = headers.iter().find(|(name, value)| {
        name.as_str().ends_with("-bin") && !is_valid_bin_value(value.as_bytes())
    });
    if let Some((name, _)) = bad_bin {
        malformed = Some(format!("malformed base64 in header {name}"));
    }
    if let Some(message) = malformed {
        return Err(refuse(StatusCode::BAD_REQUEST, Code::Internal, message));
    }
    if head.uri.authority().is_none() && hosts == 0 {
        let message = "no :authority and no host header".to_owned();
        return Err(refuse(StatusCode::BAD_REQUEST, Code::Internal, message));
    }
    if head.method != Method::POST {
        let message = format!("method {} where gRPC takes POST", head.method);
        return Err(refuse(
            StatusCode::METHOD_NOT_ALLOWED,
            Code::Internal,
            message,
        ));
    }
    if timeout == Some(Duration::ZERO) {
        let message = "deadline exceeded before the call started".to_owned();
        return Err(refuse(StatusCode::OK, Code::DeadlineExceeded, message));
    }
    // grpc-go 1.85's server has no decompressor, and only the last value counts
    if let Some(encoding) = headers.get_all(GRPC_ENCODING).iter().next_back()
        && !matches!(encoding.as_bytes(), b"" | b"identity")
    {
        let message = format!("no decompressor for grpc-encoding {encoding:?}");
        return Err(refuse(StatusCode::OK, Code::Unimplemented, message));
    }
    Ok(Start {
        content_type,
        timeout,
    })
}

/// The content type of the response to a request whose content type has
/// `subtype`, as grpc-go's `ContentType` writes it.
fn response_content_type(subtype: &[u8]) -> HeaderValue {
    const GRPC: &[u8] = b"application/grpc";
    if subtype.is_empty() {
        return HeaderValue::from_static("application/grpc");
    }
    let mut value = BytesMut::with_capacity(GRPC.len() + 1 + subtype.len());
    value.extend_from_slice(GRPC);
    value.extend_from_slice(b"+");
    value.extend_from_slice(subtype);
    HeaderValue::from_maybe_shared(value.freeze())
        .expect("checked: the subtype is a part of a header value")
}

/// The subtype of a `content-type` of gRPC's, as grpc-go's `ContentSubtype`
/// reads it: what follows `application/grpc+` or `application/grpc;`, and
/// nothing for `application/grpc` alone. None for a content type that isn't
/// gRPC's.
pub(crate) fn content_subtype(content_type: &[u8]) -> Option<&[u8]> {
    match content_type.strip_prefix(b"application/grpc")? {
        [] => Some(b""),
        [b'+' | b';', subtype @ ..] => Some(subtype),
        _ => None,
    }
}

/// Whether `value` is the value of a binary header, one whose name ends with
/// `-bin`, as grpc-go's `decodeBinHeader` decodes it: base64, with `+` and
/// `/`, padded when its length is a multiple of four and unpadded otherwise.
/// As Go's decoder does, it ignores the bits of the last character past the
/// last byte.
pub(crate) fn is_valid_bin_value(value: &[u8]) -> bool {
    fn is_digit(byte: &u8) -> bool {
        byte.is_ascii_alphanumeric() || *byte == b'+' || *byte == b'/'
    }
    let digits = match value.len() % 4 {
        // The padding, if any, is the end of the last group of four
        0 => match value {
            [rest @ .., a, b, b'=', b'='] if is_digit(a) && is_digit(b) => rest,
            [rest @ .., a, b, c, b'='] if is_digit(a) && is_digit(b) && is_digit(c) => rest,
            _ => value,
        },
        // A last character alone carries no byte
        1 => return false,
        _ => value,
    };
    digits.iter().all(is_digit)
}

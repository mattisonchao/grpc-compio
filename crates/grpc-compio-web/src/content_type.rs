//! grpc-web's content types, and the gRPC ones they stand for.

use http::HeaderValue;

/// How a grpc-web body is carried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Encoding {
    /// `application/grpc-web`: gRPC's framing, as bytes.
    Binary,
    /// `application/grpc-web-text`: the same, in base64.
    Text,
}

/// A grpc-web content type: its encoding and subtype (`proto` in
/// `application/grpc-web+proto`), if any.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WebContentType {
    pub(crate) encoding: Encoding,
    subtype: Option<String>,
}

impl WebContentType {
    /// Reads a request's content type; `None` if it isn't grpc-web's.
    /// Parameters after `;` are ignored.
    pub(crate) fn parse(value: &HeaderValue) -> Option<Self> {
        let value = value.to_str().ok()?;
        let essence = value.split(';').next()?.trim().to_ascii_lowercase();
        let rest = essence.strip_prefix("application/grpc-web")?;
        let (encoding, rest) = match rest.strip_prefix("-text") {
            Some(rest) => (Encoding::Text, rest),
            None => (Encoding::Binary, rest),
        };
        let subtype = match rest {
            "" => None,
            rest => Some(rest.strip_prefix('+').filter(|s| !s.is_empty())?.to_owned()),
        };
        Some(WebContentType { encoding, subtype })
    }

    /// The gRPC content type the call sees.
    pub(crate) fn grpc(&self) -> HeaderValue {
        self.with_base("application/grpc")
    }

    /// The content type of the response: the request's.
    pub(crate) fn web(&self) -> HeaderValue {
        match self.encoding {
            Encoding::Binary => self.with_base("application/grpc-web"),
            Encoding::Text => self.with_base("application/grpc-web-text"),
        }
    }

    fn with_base(&self, base: &str) -> HeaderValue {
        let value = match &self.subtype {
            Some(subtype) => format!("{base}+{subtype}"),
            None => base.to_owned(),
        };
        // The subtype came from a header value, and the bases are ASCII.
        HeaderValue::try_from(value).expect("a content type made of header-safe parts")
    }
}

#[cfg(test)]
mod tests;

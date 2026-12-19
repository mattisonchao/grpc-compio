//! The expected answers were observed from grpc-go 1.85's server, sending it
//! each head below.

use std::time::Duration;

use http::{Request, Uri};

use super::*;

/// A request head under construction, starting as a good gRPC request.
#[derive(Clone)]
struct Req {
    method: &'static [u8],
    authority: Option<&'static str>,
    path: &'static str,
    headers: Vec<(&'static str, &'static [u8])>,
}

fn req() -> Req {
    Req {
        method: b"POST",
        authority: Some("a:1"),
        path: "/test.Echo/Stream",
        headers: vec![("content-type", b"application/grpc"), ("te", b"trailers")],
    }
}

impl Req {
    fn method(mut self, method: &'static [u8]) -> Self {
        self.method = method;
        self
    }

    fn path(mut self, path: &'static str) -> Self {
        self.path = path;
        self
    }

    fn no_authority(mut self) -> Self {
        self.authority = None;
        self
    }

    /// Removes every `name` header.
    fn without(mut self, name: &str) -> Self {
        self.headers.retain(|(n, _)| *n != name);
        self
    }

    /// Appends one `name` header.
    fn with(mut self, name: &'static str, value: &'static [u8]) -> Self {
        self.headers.push((name, value));
        self
    }

    /// Replaces the content type with `values`, in order.
    fn content_types(mut self, values: &[&'static [u8]]) -> Self {
        self = self.without("content-type");
        for value in values {
            self = self.with("content-type", value);
        }
        self
    }

    /// The head as h2 hands it over: pseudo-headers in the method and URI,
    /// the scheme kept only with an authority.
    fn parts(&self) -> request::Parts {
        let (mut head, ()) = Request::new(()).into_parts();
        head.method = Method::from_bytes(self.method).unwrap();
        let mut uri = Uri::builder();
        if let Some(authority) = self.authority {
            uri = uri.scheme("http").authority(authority);
        }
        head.uri = uri.path_and_query(self.path).build().unwrap();
        for &(name, value) in &self.headers {
            head.headers.append(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_bytes(value).unwrap(),
            );
        }
        head
    }

    fn check(&self) -> Result<Start, Refusal> {
        check(&self.parts())
    }

    /// Asserts the call runs, answering with `content_type`.
    #[track_caller]
    fn runs(&self, content_type: &str) {
        match self.check() {
            Ok(start) => assert_eq!(start.content_type, content_type),
            Err(refusal) => panic!("refused: {refusal:?}"),
        }
    }

    /// Asserts the head is refused with this HTTP status, code and content
    /// type.
    #[track_caller]
    fn refused(&self, http: u16, code: Code, content_type: &str) {
        let refusal = self.check().expect_err("refused");
        assert_eq!(
            (refusal.http_status.as_u16(), refusal.status.code()),
            (http, code),
            "{refusal:?}"
        );
        assert_eq!(refusal.content_type, content_type);
    }

    fn message(&self) -> String {
        self.check()
            .expect_err("refused")
            .status
            .message()
            .to_owned()
    }
}

const GRPC: &str = "application/grpc";

#[test]
fn a_plain_request_runs() {
    req().runs(GRPC);
    // Extra headers that mean nothing to the check.
    req().without("te").runs(GRPC);
    req().with("user-agent", b"x").runs(GRPC);
    req().with("x-binx", b"!").runs(GRPC);
}

#[test]
fn content_type_sets_the_answer_subtype() {
    let cases: [(&[u8], &str); 5] = [
        (b"application/grpc", GRPC),
        (b"application/grpc+", GRPC),
        (b"application/grpc+proto", "application/grpc+proto"),
        (b"application/grpc+json", "application/grpc+json"),
        (
            b"application/grpc;charset=utf-8",
            "application/grpc+charset=utf-8",
        ),
    ];
    for (sent, answered) in cases {
        req().content_types(&[sent]).runs(answered);
    }
}

#[test]
fn the_last_grpc_content_type_counts() {
    req()
        .content_types(&[b"text/plain", b"application/grpc+a"])
        .runs("application/grpc+a");
    req()
        .content_types(&[b"application/grpc+a", b"text/plain"])
        .runs("application/grpc+a");
    req()
        .content_types(&[b"application/grpc+a", b"application/grpc+b"])
        .runs("application/grpc+b");
}

#[test]
fn a_content_type_not_grpcs_is_unsupported() {
    req()
        .without("content-type")
        .refused(415, Code::InvalidArgument, GRPC);
    for sent in [
        &b"application/json"[..],
        b"application/grpcx",
        b"Application/grpc",
    ] {
        req()
            .content_types(&[sent])
            .refused(415, Code::InvalidArgument, GRPC);
    }
}

#[test]
fn hosts() {
    req().with("host", b"h:1").runs(GRPC);
    req().no_authority().with("host", b"h:1").runs(GRPC);
    req().no_authority().refused(400, Code::Internal, GRPC);
    for r in [req(), req().no_authority()] {
        r.with("host", b"h:1")
            .with("host", b"h:2")
            .refused(400, Code::Internal, GRPC);
    }
}

#[test]
fn only_post_runs() {
    for method in [&b"GET"[..], b"PUT", b"post"] {
        req().method(method).refused(405, Code::Internal, GRPC);
    }
}

#[test]
fn timeouts() {
    let timeout = |r: Req| r.check().unwrap().timeout;
    assert_eq!(timeout(req()), None);
    assert_eq!(
        timeout(req().with("grpc-timeout", b"100m")),
        Some(Duration::from_millis(100))
    );
    assert_eq!(
        timeout(req().with("grpc-timeout", b"1S")),
        Some(Duration::from_secs(1))
    );
    // The last one counts, so an earlier zero is fine.
    assert_eq!(
        timeout(
            req()
                .with("grpc-timeout", b"0S")
                .with("grpc-timeout", b"2S")
        ),
        Some(Duration::from_secs(2))
    );
    for zero in [&b"0S"[..], b"0n"] {
        req()
            .with("grpc-timeout", zero)
            .refused(200, Code::DeadlineExceeded, GRPC);
    }
    req()
        .with("grpc-timeout", b"1S")
        .with("grpc-timeout", b"0S")
        .refused(200, Code::DeadlineExceeded, GRPC);
}

#[test]
fn any_malformed_timeout_refuses() {
    for values in [&[&b"1x"[..]][..], &[b""], &[b"1S", b"1x"], &[b"1x", b"1S"]] {
        let mut r = req();
        for value in values {
            r = r.with("grpc-timeout", value);
        }
        r.refused(400, Code::Internal, GRPC);
    }
}

#[test]
fn binary_headers_must_be_base64() {
    let good: [&[u8]; 3] = [b"", b"Zg", b"Zm9v"];
    for value in good {
        req().with("x-bin", value).runs(GRPC);
    }
    let bad: [&[u8]; 5] = [b"!", b"A", b"Zg=", b"-_-_", b"\xff\xff\xff\xff"];
    for value in bad {
        req()
            .with("x-bin", value)
            .refused(400, Code::Internal, GRPC);
    }
    for name in ["grpc-trace-bin", "grpc-status-details-bin"] {
        req().with(name, b"!").refused(400, Code::Internal, GRPC);
    }
}

#[test]
fn encodings_and_method_names_are_the_services_to_judge() {
    for encoding in [&b"gzip"[..], b"identity", b"", b"Identity"] {
        req().with("grpc-encoding", encoding).runs(GRPC);
    }
    req()
        .with("grpc-encoding", b"gzip")
        .with("grpc-encoding", b"identity")
        .runs(GRPC);
    req()
        .path("/test.Echo/Unknown")
        .with("grpc-encoding", b"gzip")
        .runs(GRPC);
}

/// With several faults, the first in the check order answers.
#[test]
fn the_first_fault_answers() {
    let not_grpc = || req().content_types(&[b"text/plain"]);
    let two_hosts = |r: Req| r.with("host", b"h:1").with("host", b"h:2");

    // Hosts come before the content type.
    two_hosts(not_grpc()).refused(400, Code::Internal, GRPC);
    // The content type comes before everything else.
    not_grpc()
        .with("grpc-timeout", b"1x")
        .refused(415, Code::InvalidArgument, GRPC);
    not_grpc()
        .with("x-bin", b"!")
        .refused(415, Code::InvalidArgument, GRPC);
    not_grpc()
        .no_authority()
        .refused(415, Code::InvalidArgument, GRPC);
    not_grpc()
        .method(b"GET")
        .refused(415, Code::InvalidArgument, GRPC);
    not_grpc()
        .with("grpc-timeout", b"0S")
        .refused(415, Code::InvalidArgument, GRPC);
    // Malformed values come before the authority and the method.
    req()
        .no_authority()
        .with("grpc-timeout", b"1x")
        .refused(400, Code::Internal, GRPC);
    req()
        .method(b"GET")
        .with("grpc-timeout", b"1x")
        .refused(400, Code::Internal, GRPC);
    req()
        .method(b"GET")
        .with("x-bin", b"!")
        .refused(400, Code::Internal, GRPC);
    req()
        .with("x-bin", b"!")
        .with("grpc-timeout", b"0S")
        .refused(400, Code::Internal, GRPC);
    // The authority comes before the method and the deadline.
    req()
        .no_authority()
        .method(b"GET")
        .refused(400, Code::Internal, GRPC);
    req()
        .no_authority()
        .with("grpc-timeout", b"0S")
        .refused(400, Code::Internal, GRPC);
    // The method comes before the deadline and what the service judges.
    req()
        .method(b"GET")
        .with("grpc-timeout", b"0S")
        .refused(405, Code::Internal, GRPC);
    req()
        .method(b"GET")
        .path("/test.Echo/Unknown")
        .refused(405, Code::Internal, GRPC);
    req()
        .method(b"GET")
        .with("grpc-encoding", b"gzip")
        .refused(405, Code::Internal, GRPC);
    // The deadline comes before what the service judges.
    for r in [
        req().path("/test.Echo/Unknown"),
        req().path("/x"),
        req().with("grpc-encoding", b"gzip"),
    ] {
        r.with("grpc-timeout", b"0S")
            .refused(200, Code::DeadlineExceeded, GRPC);
    }
}

#[test]
fn refusals_keep_the_requested_subtype() {
    const PROTO: &str = "application/grpc+proto";
    let proto = || req().content_types(&[b"application/grpc+proto"]);
    proto()
        .with("host", b"h:1")
        .with("host", b"h:2")
        .refused(400, Code::Internal, PROTO);
    proto()
        .with("grpc-timeout", b"1x")
        .refused(400, Code::Internal, PROTO);
    proto()
        .with("x-bin", b"!")
        .refused(400, Code::Internal, PROTO);
    proto().no_authority().refused(400, Code::Internal, PROTO);
    proto().method(b"GET").refused(405, Code::Internal, PROTO);
    proto()
        .with("grpc-timeout", b"0S")
        .refused(200, Code::DeadlineExceeded, PROTO);
    proto().with("grpc-encoding", b"gzip").runs(PROTO);
}

#[test]
fn messages_say_what_is_wrong() {
    let cases = [
        (
            req().with("host", b"h:1").with("host", b"h:2"),
            "2 host headers, where one at most is allowed",
        ),
        (req().without("content-type"), "no content-type"),
        (
            req().content_types(&[b"text/plain"]),
            "content-type \"text/plain\" is not gRPC's",
        ),
        (
            req().with("grpc-timeout", b"1x"),
            "malformed grpc-timeout \"1x\"",
        ),
        (
            req().with("x-bin", b"!"),
            "malformed base64 in header x-bin",
        ),
        (req().no_authority(), "no :authority and no host header"),
        (req().method(b"GET"), "method GET where gRPC takes POST"),
        (
            req().with("grpc-timeout", b"0S"),
            "deadline exceeded before the call started",
        ),
    ];
    for (r, message) in cases {
        assert_eq!(r.message(), message);
    }
}

#[test]
fn content_subtypes() {
    assert_eq!(content_subtype(b"application/grpc"), Some(&b""[..]));
    assert_eq!(
        content_subtype(b"application/grpc+proto"),
        Some(&b"proto"[..])
    );
    assert_eq!(content_subtype(b"application/grpc;x=y"), Some(&b"x=y"[..]));
    assert_eq!(content_subtype(b"application/grpcx"), None);
    assert_eq!(content_subtype(b"application/json"), None);
    assert_eq!(content_subtype(b""), None);
}

#[test]
fn binary_values() {
    let valid: [&[u8]; 7] = [b"", b"Zg", b"Zm8", b"Zm9v", b"Zg==", b"Zm8=", b"a+/b"];
    for value in valid {
        assert!(is_valid_bin_value(value), "{value:?}");
    }
    let invalid: [&[u8]; 8] = [
        b"A", b"Zg=", b"====", b"A===", b"Zm9v=", b"a-_b", b"Zg= ", b"=Zg=",
    ];
    for value in invalid {
        assert!(!is_valid_bin_value(value), "{value:?}");
    }
}

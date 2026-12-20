use http::{HeaderName, HeaderValue, Response};

use super::*;

fn translator(content_type: &str, cors: HeaderMap) -> WebTranslator {
    let content_type = WebContentType::parse(&HeaderValue::from_str(content_type).unwrap())
        .expect("a grpc-web content type");
    WebTranslator::new(content_type, cors)
}

/// The `name: value` lines of a trailers frame body.
fn parse_trailers_block(block: &[u8]) -> Vec<(String, String)> {
    let text = std::str::from_utf8(block).unwrap();
    text.split("\r\n")
        .filter(|line| !line.is_empty())
        .map(|line| {
            let (name, value) = line.split_once(": ").unwrap();
            (name.to_owned(), value.to_owned())
        })
        .collect()
}

#[test]
fn binary_bodies_pass_and_trailers_become_a_frame() {
    let mut web = translator("application/grpc-web+proto", HeaderMap::new());
    let message = Bytes::from_static(b"\x00\x00\x00\x00\x01x");
    assert_eq!(web.request_data(message.clone()).unwrap(), message);
    web.request_end().unwrap();
    assert_eq!(web.response_data(message.clone()), message);

    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));
    trailers.insert("grpc-message", HeaderValue::from_static("ok"));
    let frame = web.response_trailers(trailers);
    assert_eq!(frame[0], TRAILERS_FLAG);
    let len = u32::from_be_bytes(frame[1..5].try_into().unwrap()) as usize;
    assert_eq!(len, frame.len() - 5);
    assert_eq!(
        parse_trailers_block(&frame[5..]),
        [
            ("grpc-status".to_owned(), "0".to_owned()),
            ("grpc-message".to_owned(), "ok".to_owned())
        ]
    );
}

#[test]
fn text_bodies_are_base64_in_any_split() {
    // Two messages, each encoded on its own (padded), as clients may send.
    let first = b"\x00\x00\x00\x00\x02hi";
    let second = b"\x00\x00\x00\x00\x01!";
    let mut wire = STANDARD.encode(first).into_bytes();
    wire.extend_from_slice(b"\r\n");
    wire.extend(STANDARD.encode(second).into_bytes());
    let mut expected = first.to_vec();
    expected.extend_from_slice(second);
    for step in [1, 2, 3, 5, wire.len()] {
        let mut web = translator("application/grpc-web-text", HeaderMap::new());
        let mut got = Vec::new();
        for piece in wire.chunks(step) {
            got.extend_from_slice(&web.request_data(Bytes::copy_from_slice(piece)).unwrap());
        }
        web.request_end().unwrap();
        assert_eq!(got, expected, "step {step}");
    }

    let mut web = translator("application/grpc-web-text+proto", HeaderMap::new());
    let encoded = web.response_data(Bytes::from_static(first));
    assert_eq!(STANDARD.decode(&encoded).unwrap(), first);
    let frame = web.response_trailers(HeaderMap::new());
    assert_eq!(
        STANDARD.decode(&frame).unwrap(),
        [TRAILERS_FLAG, 0, 0, 0, 0]
    );
}

#[test]
fn bad_base64_fails_the_call() {
    let mut web = translator("application/grpc-web-text", HeaderMap::new());
    let error = web.request_data(Bytes::from_static(b"!!!!")).unwrap_err();
    assert_eq!(error.code(), grpc_compio::Code::Internal);
    let mut web = translator("application/grpc-web-text", HeaderMap::new());
    assert!(
        web.request_data(Bytes::from_static(b"AAA"))
            .unwrap()
            .is_empty()
    );
    let error = web.request_end().unwrap_err();
    assert_eq!(error.code(), grpc_compio::Code::Internal);
}

#[test]
fn the_response_head_takes_the_web_content_type_and_cors() {
    let mut cors = HeaderMap::new();
    cors.insert(
        HeaderName::from_static("access-control-allow-origin"),
        HeaderValue::from_static("https://a.example"),
    );
    cors.insert(VARY, HeaderValue::from_static("origin"));
    let mut web = translator("application/grpc-web-text", cors);
    let mut head = Response::new(());
    head.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
    head.headers_mut()
        .insert(CONTENT_LENGTH, HeaderValue::from_static("0"));
    head.headers_mut()
        .insert(VARY, HeaderValue::from_static("accept-encoding"));
    head.headers_mut()
        .insert("grpc-status", HeaderValue::from_static("5"));
    let (mut parts, ()) = head.into_parts();
    web.response_head(&mut parts, true);
    assert_eq!(parts.headers[CONTENT_TYPE], "application/grpc-web-text");
    assert!(!parts.headers.contains_key(CONTENT_LENGTH));
    assert_eq!(parts.headers["grpc-status"], "5");
    assert_eq!(
        parts.headers["access-control-allow-origin"],
        "https://a.example"
    );
    assert_eq!(parts.headers.get_all(VARY).iter().count(), 2);
}

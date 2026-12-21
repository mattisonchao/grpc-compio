use super::*;

fn parse(value: &str) -> Option<WebContentType> {
    WebContentType::parse(&HeaderValue::from_str(value).unwrap())
}

#[test]
fn reads_every_grpc_web_form() {
    let binary = parse("application/grpc-web").unwrap();
    assert_eq!(binary.encoding, Encoding::Binary);
    assert_eq!(binary.grpc(), "application/grpc");
    assert_eq!(binary.web(), "application/grpc-web");

    let proto = parse("Application/GRPC-Web+proto; charset=utf-8").unwrap();
    assert_eq!(proto.grpc(), "application/grpc+proto");
    assert_eq!(proto.web(), "application/grpc-web+proto");

    let text = parse("application/grpc-web-text").unwrap();
    assert_eq!(text.encoding, Encoding::Text);
    assert_eq!(text.grpc(), "application/grpc");
    assert_eq!(text.web(), "application/grpc-web-text");

    let text_proto = parse("application/grpc-web-text+proto").unwrap();
    assert_eq!(text_proto.web(), "application/grpc-web-text+proto");
}

#[test]
fn refuses_other_types() {
    for value in [
        "application/grpc",
        "application/grpc+proto",
        "application/grpc-webx",
        "application/grpc-web+",
        "text/plain",
        "",
    ] {
        assert_eq!(parse(value), None, "{value}");
    }
    let not_utf8 = HeaderValue::from_bytes(b"application/grpc-web\xff").unwrap();
    assert_eq!(WebContentType::parse(&not_utf8), None);
}

use super::*;

#[test]
fn module_names() {
    let cases = [
        ("Echo", "echo"),
        ("RouteGuide", "route_guide"),
        ("lowercase", "lowercase"),
        ("HTTPProxy", "h_t_t_p_proxy"),
        ("V2Api", "v2_api"),
    ];
    for (input, want) in cases {
        assert_eq!(snake_case(input), want, "{input}");
    }
}

#[test]
fn doc_lines_get_a_leading_space() {
    assert_eq!(
        doc_line("hello").to_string(),
        quote!(#[doc = " hello"]).to_string()
    );
    assert_eq!(
        doc_line("  indented").to_string(),
        quote!(#[doc = "  indented"]).to_string()
    );
    assert!(doc_lines::<&str>(&[]).is_empty());
}

#[test]
fn shapes() {
    assert!(!Shape::Unary.streams_requests() && !Shape::Unary.streams_responses());
    assert!(Shape::ServerStream.streams_responses() && !Shape::ServerStream.streams_requests());
    assert!(Shape::ClientStream.streams_requests() && !Shape::ClientStream.streams_responses());
    assert!(Shape::Bidi.streams_requests() && Shape::Bidi.streams_responses());
    assert_eq!(Shape::Bidi.runner().to_string(), "streaming");
    assert_eq!(Shape::Bidi.call_type().to_string(), "BidiStreaming");
}

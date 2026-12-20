use grpc_compio::server::Adapt;
use http::header::ORIGIN;
use http::{HeaderValue, Method, StatusCode};

use super::*;

fn head(method: Method, headers: &[(&str, &str)]) -> http::request::Parts {
    let mut builder = http::Request::builder()
        .method(method)
        .uri("http://host/pkg.Svc/Call");
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    builder.body(()).unwrap().into_parts().0
}

#[test]
fn translates_grpc_web_requests() {
    let layer = GrpcWebLayer::default();
    let mut parts = head(
        Method::POST,
        &[
            ("content-type", "application/grpc-web-text+proto"),
            ("content-length", "12"),
        ],
    );
    assert!(matches!(layer.adapt(&mut parts), Adapt::Translate(_)));
    assert_eq!(parts.headers[CONTENT_TYPE], "application/grpc+proto");
    assert!(!parts.headers.contains_key(CONTENT_LENGTH));
}

#[test]
fn passes_other_requests() {
    let layer = GrpcWebLayer::new();
    for headers in [&[("content-type", "application/grpc")][..], &[]] {
        let mut parts = head(Method::POST, headers);
        assert!(matches!(layer.adapt(&mut parts), Adapt::Pass));
    }
}

#[test]
fn answers_preflights_and_refused_origins_unless_cors_is_off() {
    let layer = GrpcWebLayer::new().cors(Cors::new().allow_origins(["https://ok.example"]));
    let mut preflight = head(
        Method::OPTIONS,
        &[
            ("origin", "https://ok.example"),
            ("access-control-request-method", "POST"),
        ],
    );
    let Adapt::Respond(response) = layer.adapt(&mut preflight) else {
        panic!("a preflight is answered");
    };
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let mut evil = head(
        Method::POST,
        &[
            ("origin", "https://evil.example"),
            ("content-type", "application/grpc-web"),
        ],
    );
    let Adapt::Respond(response) = layer.adapt(&mut evil) else {
        panic!("a refused origin is answered");
    };
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let mut ok = head(
        Method::POST,
        &[
            ("origin", "https://ok.example"),
            ("content-type", "application/grpc-web"),
        ],
    );
    assert!(matches!(layer.adapt(&mut ok), Adapt::Translate(_)));

    let off = layer.cors(None);
    assert!(matches!(off.adapt(&mut preflight), Adapt::Pass));
    evil.headers
        .insert(ORIGIN, HeaderValue::from_static("https://evil.example"));
    evil.headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/grpc-web"),
    );
    assert!(matches!(off.adapt(&mut evil), Adapt::Translate(_)));
}

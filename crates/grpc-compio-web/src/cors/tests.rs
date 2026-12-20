use super::*;

fn request(method: Method, headers: &[(&str, &str)]) -> http::request::Parts {
    let mut builder = http::Request::builder().method(method).uri("/pkg.Svc/Call");
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    builder.body(()).unwrap().into_parts().0
}

fn preflight(extra: &[(&str, &str)]) -> http::request::Parts {
    let mut headers = vec![
        ("origin", "https://app.example"),
        ("access-control-request-method", "POST"),
    ];
    headers.extend_from_slice(extra);
    request(Method::OPTIONS, &headers)
}

fn answered(decision: Decision) -> Response<Bytes> {
    match decision {
        Decision::Answer(response) => response,
        other => panic!("expected an answer, got {other:?}"),
    }
}

fn allowed(decision: Decision) -> HeaderMap {
    match decision {
        Decision::Allowed(headers) => headers,
        other => panic!("expected allowed, got {other:?}"),
    }
}

#[test]
fn requests_without_an_origin_get_nothing() {
    let decision = Cors::new().decide(&request(Method::POST, &[]));
    assert!(matches!(decision, Decision::SameOrigin));
}

#[test]
fn the_default_answers_any_preflight_with_what_it_asks() {
    let cors = Cors::default();
    assert_eq!(cors, Cors::new());
    let response = answered(cors.decide(&preflight(&[(
        "access-control-request-headers",
        "x-grpc-web, authorization",
    )])));
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let headers = response.headers();
    assert_eq!(headers[ACCESS_CONTROL_ALLOW_ORIGIN], "https://app.example");
    assert_eq!(headers[VARY], "origin");
    assert_eq!(headers[ACCESS_CONTROL_ALLOW_METHODS], "POST, OPTIONS");
    assert_eq!(
        headers[ACCESS_CONTROL_ALLOW_HEADERS],
        "x-grpc-web, authorization"
    );
    assert_eq!(headers[ACCESS_CONTROL_MAX_AGE], "86400");
    assert!(!headers.contains_key(ACCESS_CONTROL_ALLOW_CREDENTIALS));
    // A preflight that asks for no headers gets none listed.
    let response = answered(cors.decide(&preflight(&[])));
    assert!(
        !response
            .headers()
            .contains_key(ACCESS_CONTROL_ALLOW_HEADERS)
    );
}

#[test]
fn a_narrowed_config_lists_what_it_allows() {
    let cors = Cors::new()
        .allow_origins(["https://app.example"])
        .allow_origins([String::from("https://other.example")])
        .allow_headers([http::header::AUTHORIZATION])
        .allow_headers([HeaderName::from_static("x-tenant")])
        .expose_headers([HeaderName::from_static("x-trace")])
        .allow_credentials(true)
        .max_age(None);
    let response = answered(cors.decide(&preflight(&[(
        "access-control-request-headers",
        "x-anything",
    )])));
    let headers = response.headers();
    assert_eq!(
        headers[ACCESS_CONTROL_ALLOW_HEADERS],
        "content-type, x-grpc-web, x-user-agent, grpc-timeout, grpc-accept-encoding, authorization, x-tenant"
    );
    assert_eq!(headers[ACCESS_CONTROL_ALLOW_CREDENTIALS], "true");
    assert!(!headers.contains_key(ACCESS_CONTROL_MAX_AGE));

    let headers = allowed(cors.decide(&request(
        Method::POST,
        &[("origin", "https://other.example")],
    )));
    assert_eq!(
        headers[ACCESS_CONTROL_ALLOW_ORIGIN],
        "https://other.example"
    );
    assert_eq!(headers[ACCESS_CONTROL_ALLOW_CREDENTIALS], "true");
    assert_eq!(
        headers[ACCESS_CONTROL_EXPOSE_HEADERS],
        "grpc-status, grpc-message, grpc-status-details-bin, grpc-encoding, x-trace"
    );
    assert!(!headers.contains_key(ACCESS_CONTROL_ALLOW_METHODS));
}

#[test]
fn other_origins_are_forbidden() {
    let cors = Cors::new().allow_origins(["https://app.example"]);
    for parts in [
        request(Method::POST, &[("origin", "https://evil.example")]),
        request(
            Method::OPTIONS,
            &[
                ("origin", "https://APP.example"),
                ("access-control-request-method", "POST"),
            ],
        ),
    ] {
        let response = answered(cors.decide(&parts));
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert!(response.headers().is_empty());
        assert!(response.body().is_empty());
    }
    // A plain OPTIONS (no preflight) from an allowed origin is a request.
    let headers = allowed(cors.decide(&request(
        Method::OPTIONS,
        &[("origin", "https://app.example")],
    )));
    assert!(headers.contains_key(ACCESS_CONTROL_EXPOSE_HEADERS));
}

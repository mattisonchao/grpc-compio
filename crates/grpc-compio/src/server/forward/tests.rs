use super::*;

fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in pairs {
        headers.insert(*name, HeaderValue::from_static(value));
    }
    headers
}

#[test]
fn each_mode_decides_by_the_opt_in_header() {
    let plain = headers(&[]);
    let follows = headers(&[("grpc-compio-redirect", "1")]);
    let other = headers(&[("grpc-compio-redirect", "0")]);
    assert!(!RemoteCalls::Redirect.forwards(&plain));
    assert!(!RemoteCalls::Redirect.forwards(&follows));
    assert!(RemoteCalls::Forward.forwards(&plain));
    assert!(RemoteCalls::Forward.forwards(&follows));
    assert!(RemoteCalls::Auto.forwards(&plain));
    assert!(RemoteCalls::Auto.forwards(&other), "only `1` opts in");
    assert!(!RemoteCalls::Auto.forwards(&follows));
    assert_eq!(RemoteCalls::default(), RemoteCalls::Auto);
}

#[test]
fn the_forwarded_head_keeps_the_metadata_and_marks_the_call() {
    let (mut head, ()) = Request::builder()
        .method("POST")
        .uri("http://client-facing:50051/pkg.Svc/Method")
        .header("content-type", "application/grpc+proto")
        .header("grpc-encoding", "gzip")
        .header("grpc-timeout", "5S")
        .header("authorization", "Bearer token")
        .header("x-user", "a")
        .header("te", "trailers")
        .header("connection", "keep-alive")
        .header("host", "client-facing")
        .body(())
        .unwrap()
        .into_parts();
    head.headers.append("x-user", HeaderValue::from_static("b"));
    assert!(!was_forwarded(&head.headers));
    let target: Authority = "10.0.0.2:7000".parse().unwrap();
    let forwarded = forwarded_head(&head, &target, Scheme::HTTPS);
    assert_eq!(forwarded.method(), Method::POST);
    assert_eq!(
        forwarded.uri().to_string(),
        "https://10.0.0.2:7000/pkg.Svc/Method"
    );
    let sent = forwarded.headers();
    assert!(was_forwarded(sent));
    assert_eq!(sent["content-type"], "application/grpc+proto");
    assert_eq!(sent["grpc-encoding"], "gzip");
    assert_eq!(sent["authorization"], "Bearer token");
    assert_eq!(sent["te"], "trailers");
    let users: Vec<_> = sent.get_all("x-user").iter().collect();
    assert_eq!(users, ["a", "b"]);
    for gone in ["grpc-timeout", "connection", "host"] {
        assert!(!sent.contains_key(gone), "{gone} is not forwarded");
    }
}

#[test]
fn a_head_without_a_path_is_forwarded_to_the_root() {
    let (head, ()) = Request::builder()
        // Authority form: no path at all.
        .uri("client-facing:50051")
        .body(())
        .unwrap()
        .into_parts();
    let target: Authority = "10.0.0.2:7000".parse().unwrap();
    let forwarded = forwarded_head(&head, &target, Scheme::HTTP);
    assert_eq!(forwarded.uri().to_string(), "http://10.0.0.2:7000/");
}

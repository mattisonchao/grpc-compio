use std::time::Duration;

use super::*;

fn cookie() -> SessionCookie {
    SessionCookie {
        name: "grpc-session".into(),
        path: "/".into(),
        ttl: Some(Duration::from_secs(60)),
    }
}

#[test]
fn round_trip() {
    let addr: SocketAddr = "10.0.0.1:8080".parse().unwrap();
    let set = set_cookie(&cookie(), &[addr], "c1");
    assert!(set.starts_with("grpc-session="), "{set}");
    assert!(set.contains("; HttpOnly") && set.contains("; Path=/") && set.contains("; Max-Age=60"));
    let value = set.split(';').next().unwrap();
    let s = from_request(["other=1", value], "grpc-session").unwrap();
    assert_eq!(s.addresses, [addr]);
    assert_eq!(s.cluster, "c1");

    // IPv6, several cookies in one header, a quoted value.
    let addr6: SocketAddr = "[::1]:1".parse().unwrap();
    let v = STANDARD.encode(format!("{addr6};c2"));
    let s = from_request(
        [format!("a=b; grpc-session=\"{v}\"").as_str()],
        "grpc-session",
    )
    .unwrap();
    assert_eq!((s.addresses, s.cluster.as_str()), (vec![addr6], "c2"));
}

#[test]
fn without_cluster_or_malformed() {
    let v = STANDARD.encode("10.0.0.1:80");
    let s = from_request([format!("grpc-session={v}").as_str()], "grpc-session").unwrap();
    assert_eq!(s.cluster, "");
    assert_eq!(from_request(["grpc-session=!!!"], "grpc-session"), None);
    let bad = STANDARD.encode("not-an-address;c");
    assert_eq!(
        from_request([format!("grpc-session={bad}").as_str()], "grpc-session"),
        None
    );
    let half = STANDARD.encode("10.0.0.1:80,nope;c");
    assert_eq!(
        from_request([format!("grpc-session={half}").as_str()], "grpc-session"),
        None
    );
    assert_eq!(from_request(["x=1"], "grpc-session"), None);
}

#[test]
fn every_address_of_the_endpoint_is_in_the_cookie() {
    // gRFC A61: a comma-separated list, the one used first.
    let addrs: Vec<SocketAddr> = vec!["10.0.0.1:80".parse().unwrap(), "[::1]:80".parse().unwrap()];
    let set = set_cookie(&cookie(), &addrs, "c");
    let value = set.split(';').next().unwrap();
    let encoded = value.strip_prefix("grpc-session=").unwrap();
    let text = String::from_utf8(STANDARD.decode(encoded).unwrap()).unwrap();
    assert_eq!(text, "10.0.0.1:80,[::1]:80;c");
    let s = from_request([value], "grpc-session").unwrap();
    assert_eq!(s.addresses, addrs);
}

/// A cookie without a path or a TTL sets neither attribute.
#[test]
fn set_cookie_without_path_or_ttl() {
    let bare = SessionCookie {
        name: "s".into(),
        path: String::new(),
        ttl: None,
    };
    let set = set_cookie(&bare, &["10.0.0.1:80".parse().unwrap()], "c");
    assert_eq!(
        set,
        format!("s={}; HttpOnly", STANDARD.encode("10.0.0.1:80;c"))
    );
}

/// A cookie header pair without `=` is skipped, not the whole header.
#[test]
fn skips_a_pair_without_a_value() {
    let v = STANDARD.encode("10.0.0.1:80;c");
    let s = from_request([format!("flag; grpc-session={v}").as_str()], "grpc-session").unwrap();
    assert_eq!(s.cluster, "c");
}

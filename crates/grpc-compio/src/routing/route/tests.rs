use super::*;

#[test]
fn from_bytes_is_xxh3_64_with_seed_0() {
    // XXH3-64 test vectors, computed with the xxhash-rust crate; the empty
    // input's value is the one the XXH3 reference publishes.
    assert_eq!(RouteKey::from_bytes(b"").get(), 0x2d06_8005_38d3_94c2);
    assert_eq!(
        RouteKey::from_bytes(b"tenant-a").get(),
        0x635c_5beb_e6e5_f781
    );
}

#[test]
fn numbers_round_trip() {
    let key = RouteKey::from(42);
    assert_eq!(key.get(), 42);
    assert_eq!(u64::from(key), 42);
    assert_eq!(key.to_string(), "42");
}

#[test]
fn closures_are_routers() {
    fn route(router: &impl Router, shard: Option<&str>) -> Route {
        let mut metadata = MetadataMap::new();
        if let Some(shard) = shard {
            metadata.insert("shard-id", shard.parse().unwrap());
        }
        router.route(&RouteRequest::new(
            Some("db.example"),
            "/test.Svc/Get",
            &metadata,
        ))
    }
    let router = |req: &RouteRequest| match req.metadata().get("shard-id") {
        Some(id) => Route::Key(RouteKey::from_bytes(id.as_encoded_bytes())),
        None => Route::Here,
    };
    assert!(matches!(route(&router, None), Route::Here));
    let Route::Key(key) = route(&router, Some("7")) else {
        panic!("a shard-id gives a key");
    };
    assert_eq!(key, RouteKey::from_bytes(b"7"));
}

#[test]
fn a_route_request_names_the_service() {
    let metadata = MetadataMap::new();
    let req = RouteRequest::new(Some("db.example"), "/pkg.Echo/Say", &metadata);
    assert_eq!(req.authority(), Some("db.example"));
    assert_eq!(req.path(), "/pkg.Echo/Say");
    assert_eq!(req.service(), "pkg.Echo");
    let service = |path| RouteRequest::new(None, path, &metadata).service();
    assert_eq!(service("/pkg.Echo/"), "pkg.Echo");
    assert_eq!(service("pkg.Echo/Say"), "");
    assert_eq!(service("/x"), "");
}

#[cfg(feature = "server")]
#[test]
fn the_message_is_unread_until_set() {
    let metadata = MetadataMap::new();
    let req = RouteRequest::new(None, "/pkg.Echo/Say", &metadata);
    assert_eq!(req.message(), None);
    assert!(!req.message_missing());
    let read = req.with_message(Some(FirstMessage {
        bytes: b"key",
        missing: false,
    }));
    assert_eq!(read.message(), Some(&b"key"[..]));
    assert!(!read.message_missing());
    let empty = req.with_message(Some(FirstMessage {
        bytes: b"",
        missing: false,
    }));
    assert_eq!(empty.message(), Some(&b""[..]));
    assert!(!empty.message_missing(), "an empty message is a message");
    let missing = req.with_message(Some(FirstMessage {
        bytes: b"",
        missing: true,
    }));
    assert_eq!(missing.message(), Some(&b""[..]));
    assert!(missing.message_missing());
}

#[test]
fn a_route_request_says_whether_its_client_follows_redirects() {
    let mut metadata = MetadataMap::new();
    let req = RouteRequest::new(None, "/pkg.Svc/M", &metadata);
    assert!(!req.follows_redirects());
    metadata.insert("grpc-compio-redirect", "1".parse().expect("ascii"));
    let req = RouteRequest::new(None, "/pkg.Svc/M", &metadata);
    assert!(req.follows_redirects());
}

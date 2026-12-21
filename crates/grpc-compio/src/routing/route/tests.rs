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
        router.route("/test.Svc/Get", &metadata)
    }
    let router = |_path: &str, metadata: &MetadataMap| match metadata.get("shard-id") {
        Some(id) => Route::Key(RouteKey::from_bytes(id.as_encoded_bytes())),
        None => Route::Here,
    };
    assert!(matches!(route(&router, None), Route::Here));
    let Route::Key(key) = route(&router, Some("7")) else {
        panic!("a shard-id gives a key");
    };
    assert_eq!(key, RouteKey::from_bytes(b"7"));
}

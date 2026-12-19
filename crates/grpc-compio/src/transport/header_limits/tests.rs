use super::*;

fn limits(soft: Option<u32>, hard: Option<u32>) -> HeaderLimits {
    let mut limits = HeaderLimits::default();
    limits.set_soft(soft);
    limits.set_hard(hard);
    limits
}

#[test]
fn defaults_are_grpc_cpps() {
    let limits = HeaderLimits::default();
    assert_eq!((limits.soft(), limits.hard()), (8 * 1024, 16 * 1024));
}

#[test]
fn an_unset_limit_follows_the_other_as_grpc_cpp_derives_it() {
    // A large hard limit raises the soft one to 80% of it.
    assert_eq!(limits(None, Some(100_000)).soft(), 80_000);
    // A small one leaves 8 KiB, capped at the hard limit.
    assert_eq!(limits(None, Some(4096)).soft(), 4096);
    // A large soft limit raises the hard one to 125% of it.
    assert_eq!(limits(Some(80_000), None).hard(), 100_000);
    assert_eq!(limits(Some(1000), None).hard(), 16 * 1024);
    // Both set: as set, the soft never above the hard.
    let both = limits(Some(50_000), Some(20_000));
    assert_eq!((both.soft(), both.hard()), (20_000, 20_000));
}

#[test]
fn under_the_soft_limit_nothing_is_refused() {
    let limits = HeaderLimits::default();
    assert!(limits.check(8 * 1024, "metadata", |_| 0).is_ok());
}

#[test]
fn over_the_hard_limit_everything_is_refused() {
    let status = HeaderLimits::default()
        .check(16 * 1024 + 1, "request metadata", |_| unreachable!())
        .unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(
        status.message(),
        "request metadata of 16385 bytes exceeds the hard limit of 16384 bytes"
    );
}

#[test]
fn between_the_limits_the_chance_grows_toward_the_hard_limit() {
    let limits = limits(Some(1000), Some(2000));
    let refused = |size: usize| {
        (0..1000)
            .filter(|draw| {
                limits
                    .check(size, "metadata", |bound| {
                        assert_eq!(bound, 1000);
                        *draw
                    })
                    .is_err()
            })
            .count()
    };
    assert_eq!(refused(1000), 0);
    assert_eq!(refused(1001), 1);
    assert_eq!(refused(1500), 500);
    assert_eq!(refused(2000), 1000);
    let status = limits.check(1500, "metadata", |_| 0).unwrap_err();
    assert_eq!(
        status.message(),
        "metadata of 1500 bytes exceeds the soft limit of 1000 bytes"
    );
}

#[test]
fn equal_limits_refuse_only_above_them() {
    let limits = limits(Some(1000), Some(1000));
    assert!(limits.check(1000, "metadata", |_| unreachable!()).is_ok());
    assert!(limits.check(1001, "metadata", |_| unreachable!()).is_err());
}

#[test]
fn the_peer_limit_applies_once_announced() {
    assert!(check_peer_limit(1_000_000, None, "metadata").is_ok());
    assert!(check_peer_limit(100, Some(100), "metadata").is_ok());
    let status = check_peer_limit(101, Some(100), "request metadata").unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(
        status.message(),
        "request metadata of 101 bytes exceeds the peer's limit of 100 bytes"
    );
}

#[test]
fn sizes_count_as_http2_does() {
    let mut headers = HeaderMap::new();
    headers.insert("x-a", "bc".parse().unwrap());
    assert_eq!(headers_size(&headers), 3 + 2 + 32);
    assert_eq!(response_size(&headers), 7 + 3 + 32 + 37);
    let (head, ()) = http::Request::post("http://host:1/pkg.Svc/M")
        .header("x-a", "bc")
        .body(())
        .unwrap()
        .into_parts();
    let want = (7 + 4 + 32) + (7 + 4 + 32) + (10 + 6 + 32) + (5 + 10 + 32) + 37;
    assert_eq!(request_size(&head), want);
}

use std::time::{Duration, Instant};

use super::*;

/// HTTP/3 working for a server that never advertised it (an endpoint set
/// to HTTP/3 outright) leaves the cache as it was: no entry appears, and a
/// server that did advertise keeps its own state.
#[test]
fn success_for_an_unknown_server_changes_nothing() {
    let now = Instant::now();
    let mut cache = Http3Cache::default();
    cache.succeeded("never.example:443");
    assert!(cache.servers.is_empty());
    assert_eq!(cache.http3_port("never.example:443", now), None);

    assert!(cache.advertised("h3.example:443", r#"h3=":8443""#, now));
    cache.failed("h3.example:443", now);
    cache.succeeded("never.example:443");
    assert_eq!(cache.servers.len(), 1);
    // The advertised server is still backing off.
    assert_eq!(cache.http3_port("h3.example:443", now), None);
    assert_eq!(
        cache.http3_port("h3.example:443", now + Duration::from_secs(3600)),
        Some(8443)
    );
}

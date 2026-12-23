//! The built-in resolvers: a static list, and DNS.

use std::net::SocketAddr;
use std::time::Duration;

use grpc_compio::client::__internal::NameResolver;
use grpc_compio::client::resolver::{DnsResolver, Resolver, StaticResolver};
use grpc_compio::{Status, rt};

/// The addresses of `resolver`'s next update: a `DnsResolver` is a
/// `NameResolver`, whose endpoints have one address each.
async fn lookup(resolver: &mut DnsResolver) -> Result<Vec<SocketAddr>, Status> {
    let update = NameResolver::next(resolver).await?;
    Ok(update
        .endpoints
        .into_iter()
        .flat_map(|endpoint| endpoint.addresses)
        .collect())
}

#[test]
fn static_resolver_produces_its_list_once() {
    rt::test(|| async {
        let addrs: Vec<SocketAddr> =
            vec!["10.0.0.1:1".parse().unwrap(), "10.0.0.2:1".parse().unwrap()];
        let mut resolver = StaticResolver::new(addrs.clone());
        assert_eq!(Resolver::next(&mut resolver).await.unwrap(), addrs);
        // Nothing more: the next call waits forever.
        let more = rt::timeout(Duration::from_millis(100), Resolver::next(&mut resolver)).await;
        assert!(more.is_err());
    });
}

#[test]
fn dns_resolves_localhost_and_refreshes() {
    rt::test(|| async {
        let mut resolver =
            DnsResolver::new("localhost", 50051).refresh_interval(Duration::from_millis(200));
        let first = lookup(&mut resolver).await.unwrap();
        assert!(!first.is_empty());
        assert!(
            first
                .iter()
                .all(|a| a.port() == 50051 && a.ip().is_loopback())
        );
        let start = rt::now();
        let second = lookup(&mut resolver).await.unwrap();
        assert!(rt::now() - start >= Duration::from_millis(200));
        assert_eq!(first, second);
    });
}

#[test]
fn dns_looks_again_only_when_asked_and_not_too_soon() {
    rt::test(|| async {
        let mut resolver = DnsResolver::new("localhost", 50051)
            .min_time_between_resolutions(Duration::from_millis(200));
        let first = lookup(&mut resolver).await.unwrap();
        // No polling: nothing comes unless the channel asks.
        let unasked = rt::timeout(Duration::from_millis(300), lookup(&mut resolver)).await;
        assert!(unasked.is_err(), "looked up without being asked");
        // Asked 300 ms after the last lookup: at once.
        resolver.resolve_now();
        assert_eq!(lookup(&mut resolver).await.unwrap(), first);
        // Asked right after: not before the 200 ms from that lookup are
        // up (most of them still to come).
        let start = rt::now();
        resolver.resolve_now();
        lookup(&mut resolver).await.unwrap();
        assert!(rt::now() - start >= Duration::from_millis(150));
    });
}

#[test]
fn dns_reports_unknown_hosts() {
    rt::test(|| async {
        let mut resolver = DnsResolver::new("no-such-host.invalid", 1);
        assert!(lookup(&mut resolver).await.is_err());
    });
}

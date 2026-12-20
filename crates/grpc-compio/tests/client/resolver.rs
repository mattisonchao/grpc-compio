//! The built-in resolvers: a static list, and DNS. Runs on compio and on
//! compio-sim.

use std::net::SocketAddr;
use std::time::Duration;

use grpc_compio::client::resolver::{DnsResolver, NameResolver, Resolver, StaticResolver};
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

#[cfg(compio_sim)]
mod sim {
    use std::net::{IpAddr, Ipv4Addr};

    use super::*;

    /// Points `name` at `ips`, replacing what it named before.
    #[cfg(compio_sim)]
    fn register_host(name: &str, ips: Vec<IpAddr>) {
        compio_sim::net::remove_host(name);
        for ip in ips {
            compio_sim::net::add_host(name, ip);
        }
    }

    fn ip(last: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, last))
    }

    fn addrs(ips: &[u8], port: u16) -> Vec<SocketAddr> {
        ips.iter().map(|&i| SocketAddr::new(ip(i), port)).collect()
    }

    #[test]
    fn dns_does_not_poll_unless_told_to() {
        rt::test(|| async {
            register_host("svc", vec![ip(1), ip(2)]);
            let mut resolver = DnsResolver::new("svc", 7);
            assert_eq!(lookup(&mut resolver).await.unwrap(), addrs(&[1, 2], 7));
            register_host("svc", vec![ip(2), ip(3)]);
            let unasked = rt::timeout(Duration::from_secs(10 * 60), lookup(&mut resolver)).await;
            assert!(unasked.is_err(), "looked up without being asked");
            // Opt-in polling picks the change up on the next refresh.
            let mut resolver = DnsResolver::new("svc", 7).refresh_interval(Duration::from_secs(30));
            assert_eq!(lookup(&mut resolver).await.unwrap(), addrs(&[2, 3], 7));
            register_host("svc", vec![ip(4)]);
            let start = rt::now();
            assert_eq!(lookup(&mut resolver).await.unwrap(), addrs(&[4], 7));
            assert_eq!(rt::now() - start, Duration::from_secs(30));
        });
    }

    #[test]
    fn resolve_now_looks_again_30_s_after_the_last_lookup() {
        rt::test(|| async {
            register_host("svc", vec![ip(1)]);
            let mut resolver = DnsResolver::new("svc", 7);
            lookup(&mut resolver).await.unwrap();
            let start = rt::now();
            resolver.resolve_now();
            lookup(&mut resolver).await.unwrap();
            // At most one lookup every 30 s, as gRPC C++ and grpc-go.
            assert_eq!(rt::now() - start, Duration::from_secs(30));
            rt::sleep(Duration::from_secs(45)).await;
            let start = rt::now();
            resolver.resolve_now();
            lookup(&mut resolver).await.unwrap();
            assert_eq!(rt::now(), start);
        });
    }

    #[test]
    fn dns_retries_failed_lookups_with_backoff() {
        rt::test(|| async {
            let mut resolver = DnsResolver::new("later", 7);
            assert!(lookup(&mut resolver).await.is_err());
            let start = rt::now();
            assert!(lookup(&mut resolver).await.is_err());
            assert_eq!(rt::now() - start, Duration::from_secs(1));
            register_host("later", vec![ip(4)]);
            let start = rt::now();
            assert_eq!(lookup(&mut resolver).await.unwrap(), addrs(&[4], 7));
            assert_eq!(rt::now() - start, Duration::from_secs(2));
        });
    }
}

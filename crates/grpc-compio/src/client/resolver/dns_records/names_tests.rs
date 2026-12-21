//! How names are tried, as gRPC C++ on c-ares does (#128): the search list
//! and `ndots`, the host table and the lookup order, localhost and
//! `.onion` names.

use std::net::{Ipv4Addr, Ipv6Addr};

use super::tests::fake::FakeDns;
use super::tests::quick;
use super::*;
use crate::rt;

fn strings(names: &[&str]) -> Vec<String> {
    names.iter().map(|s| (*s).to_owned()).collect()
}

// --- configuration ---

#[test]
fn resolv_conf_gives_the_search_list_and_ndots() {
    let config = DnsConfig::parse("search a.example. b.example\noptions ndots:3 ndots:x\n");
    assert_eq!(config.search, strings(&["a.example", "b.example"]));
    assert_eq!(config.ndots, 3);
    // The last of `search` and `domain` wins.
    let config = DnsConfig::parse("search a.example\ndomain c.example d.example\n");
    assert_eq!(config.search, strings(&["c.example"]));
    let config = DnsConfig::parse("domain c.example\nsearch a.example .\n");
    assert_eq!(config.search, strings(&["a.example"]));
    // Defaults: no search list, ndots 1, DNS only.
    let config = DnsConfig::parse("nameserver 10.0.0.1\n");
    assert!(config.search.is_empty());
    assert_eq!(config.ndots, 1);
    assert_eq!(config.hosts, None);
    assert_eq!(config.lookups, [Source::Dns]);
}

#[test]
fn the_environment_overrides_resolv_conf() {
    let config = DnsConfig::parse("search a.example\noptions ndots:2\n")
        .with_env(Some("x.example\ty.example"), Some("ndots:4 attempts:3"));
    assert_eq!(config.search, strings(&["x.example", "y.example"]));
    assert_eq!(config.ndots, 4);
    assert_eq!(config.attempts, 3);
    let config = DnsConfig::parse("search a.example\n").with_env(None, None);
    assert_eq!(config.search, strings(&["a.example"]));
}

#[test]
fn nsswitch_gives_the_lookup_order() {
    assert_eq!(
        lookups(""),
        [Source::Files, Source::Dns],
        "c-ares's default"
    );
    assert_eq!(
        lookups("# hosts\npasswd: files\nhosts: files mdns4_minimal [NOTFOUND=return] dns\n"),
        [Source::Files, Source::Dns]
    );
    assert_eq!(
        lookups("hosts:  DNS file dns\n"),
        [Source::Dns, Source::Files]
    );
    assert_eq!(lookups("hosts: resolve\n"), [Source::Dns]);
    assert_eq!(
        lookups("hosts: mdns\nnot a line\n"),
        [Source::Files, Source::Dns]
    );
}

#[test]
fn the_system_config_reads_the_host_table_and_a_server_keeps_its_own_servers() {
    rt::test(|| async {
        let system = DnsConfig::system();
        assert_eq!(system.hosts.as_deref(), Some(HOSTS));
        let server: SocketAddr = "10.9.9.9:53".parse().unwrap();
        let config = DnsConfig::server(server).with_system_names();
        assert_eq!(config.servers, [server]);
        assert_eq!(config.search, system.search);
        assert_eq!(config.ndots, system.ndots);
        assert_eq!(config.lookups, system.lookups);
        assert_eq!(config.hosts, system.hosts);
        assert_eq!(config.try_timeout, TRY_TIMEOUT);
    });
}

// --- the names tried ---

#[test]
fn search_names_follow_c_ares() {
    let search = strings(&["a.example", "b.example"]);
    // Fewer dots than ndots: the search domains first, then as is.
    assert_eq!(
        search_names("svc", &search, 1),
        ["svc.a.example", "svc.b.example", "svc"]
    );
    // At least ndots dots: as is first.
    assert_eq!(
        search_names("svc.ns", &search, 1),
        ["svc.ns", "svc.ns.a.example", "svc.ns.b.example"]
    );
    assert_eq!(
        search_names("svc.ns", &search, 5),
        ["svc.ns.a.example", "svc.ns.b.example", "svc.ns"]
    );
    // A trailing dot: as is only.
    assert_eq!(search_names("svc.", &search, 1), ["svc."]);
    // No search list: as is.
    assert_eq!(search_names("svc", &[], 1), ["svc"]);
    assert_eq!(search_names("svc", &[], 0), ["svc"]);
}

#[test]
fn the_host_table_matches_names_and_aliases() {
    let table = "# comment\n\
                 127.0.0.1 localhost\n\
                 10.0.0.1 Svc.Example svc # the service\n\
                 fe80::1%eth0 svc\n\
                 2001:db8::1 svc.example.\n\
                 not-an-ip svc\n\
                 \n\
                 10.0.0.2\n";
    let ips = |name| hosts_lookup(table, name);
    assert_eq!(
        ips("svc.example"),
        [
            IpAddr::from(Ipv4Addr::new(10, 0, 0, 1)),
            "2001:db8::1".parse().unwrap()
        ]
    );
    assert_eq!(ips("SVC."), [IpAddr::from(Ipv4Addr::new(10, 0, 0, 1))]);
    assert!(ips("other").is_empty());
}

#[test]
fn localhost_and_onion_names() {
    for name in ["localhost", "LOCALHOST.", "a.localhost", "a.localhost."] {
        assert!(is_localhost(name), "{name}");
    }
    assert!(!is_localhost("localhost.example"));
    for name in ["onion", "x.onion", "x.ONION."] {
        assert!(is_onion(name), "{name}");
    }
    assert!(!is_onion("onion.example"));
    assert_eq!(
        loopback(vec![Ipv4Addr::LOCALHOST.into()]),
        [
            IpAddr::from(Ipv6Addr::LOCALHOST),
            Ipv4Addr::LOCALHOST.into()
        ]
    );
}

// --- search() against a server ---

/// `quick` with a search list.
fn searching(dns: &FakeDns, search: &[&str], ndots: u32) -> DnsConfig {
    DnsConfig {
        search: strings(search),
        ndots,
        ..quick(vec![dns.addr()])
    }
}

/// The names `dns` was asked about, in order.
fn asked(dns: &FakeDns) -> Vec<String> {
    dns.queries().into_iter().map(|(name, _, _)| name).collect()
}

#[test]
fn search_tries_each_name_until_one_has_records() {
    rt::test(|| async {
        let dns = FakeDns::start().await;
        dns.ip("svc.b.example", Ipv4Addr::new(10, 0, 0, 7));
        let config = searching(&dns, &["a.example", "b.example"], 1);
        let found = search(&config, "svc", RecordType::A).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(asked(&dns), ["svc.a.example", "svc.b.example"]);
        // Nothing anywhere: no records, every name tried.
        let none = search(&config, "nosuch", RecordType::A).await.unwrap();
        assert!(none.is_empty());
        assert_eq!(
            asked(&dns)[2..],
            ["nosuch.a.example", "nosuch.b.example", "nosuch"]
        );
    });
}

#[test]
fn search_moves_past_servfail_only_for_a_single_label_name() {
    rt::test(|| async {
        let dns = FakeDns::start().await;
        dns.fail("svc", ResponseCode::ServFail)
            .fail("svc.a.example", ResponseCode::Refused)
            .fail("svc.b.example", ResponseCode::ServFail)
            .ip("svc.c.example", Ipv4Addr::new(10, 0, 0, 8));
        // A single-label name tried last, after the domains.
        let config = searching(&dns, &["a.example", "b.example", "c.example"], 2);
        // The domains' errors end the search: they're not single-label.
        let error = search(&config, "svc", RecordType::A).await.unwrap_err();
        assert!(
            matches!(error, DnsError::Server(ResponseCode::Refused)),
            "{error}"
        );
        // As is first (ndots 0): its SERVFAIL moves on.
        let config = searching(&dns, &["c.example"], 0);
        assert_eq!(
            search(&config, "svc", RecordType::A).await.unwrap().len(),
            1
        );
        // A SERVFAIL as the last name is the search's error.
        let config = searching(&dns, &["nowhere.example"], 1);
        let error = search(&config, "svc", RecordType::A).await.unwrap_err();
        assert!(
            matches!(error, DnsError::Server(ResponseCode::ServFail)),
            "{error}"
        );
    });
}

// --- lookup_ip: host table, DNS, localhost ---

/// A host table at a fresh path, written now (once per seed under the
/// simulator).
fn host_table(name: &str, text: &str) -> Rc<str> {
    let path =
        std::env::temp_dir().join(format!("grpc-compio-hosts-{name}-{}", std::process::id()));
    let path_str: Rc<str> = path.to_string_lossy().into();
    let text = text.to_owned();
    rt::on_the_real_disk(move || std::fs::write(path, text)).unwrap();
    path_str
}

#[test]
fn addresses_come_from_the_host_table_then_dns_in_order() {
    rt::test(|| async {
        let dns = FakeDns::start().await;
        dns.ip("svc.test", Ipv4Addr::new(10, 0, 0, 1))
            .ip("dns-only.test", Ipv4Addr::new(10, 0, 0, 2));
        let hosts = host_table("order", "192.0.2.1 svc.test\n2001:db8::9 svc.test\n");
        let config = DnsConfig {
            hosts: Some(hosts),
            lookups: vec![Source::Files, Source::Dns],
            ..quick(vec![dns.addr()])
        };
        let port = 443;
        // The host table first: DNS isn't asked.
        assert_eq!(
            lookup_ip(&config, "svc.test", port).await.unwrap(),
            [
                SocketAddr::new("2001:db8::9".parse().unwrap(), port),
                SocketAddr::new(Ipv4Addr::new(192, 0, 2, 1).into(), port),
            ]
        );
        assert!(asked(&dns).is_empty());
        // Not in the table: DNS.
        assert_eq!(
            lookup_ip(&config, "dns-only.test", port).await.unwrap(),
            [SocketAddr::new(Ipv4Addr::new(10, 0, 0, 2).into(), port)]
        );
        // DNS first, as nsswitch.conf may say.
        let config = DnsConfig {
            lookups: vec![Source::Dns, Source::Files],
            ..config
        };
        assert_eq!(
            lookup_ip(&config, "svc.test", port).await.unwrap(),
            [SocketAddr::new(Ipv4Addr::new(10, 0, 0, 1).into(), port)]
        );
        // Neither knows it.
        let error = lookup_ip(&config, "nosuch.test", port).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        // A host table that can't be read knows nothing.
        let config = DnsConfig {
            hosts: Some("/nonexistent/hosts".into()),
            lookups: vec![Source::Files],
            ..quick(vec![dns.addr()])
        };
        let error = lookup_ip(&config, "svc.test", port).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    });
}

#[test]
fn addresses_go_through_the_search_list() {
    rt::test(|| async {
        let dns = FakeDns::start().await;
        dns.ip("svc.ns.svc.cluster.local", Ipv4Addr::new(10, 1, 0, 1));
        let config = searching(&dns, &["ns.svc.cluster.local", "svc.cluster.local"], 5);
        assert_eq!(
            lookup_ip(&config, "svc", 80).await.unwrap(),
            [SocketAddr::new(Ipv4Addr::new(10, 1, 0, 1).into(), 80)]
        );
    });
}

#[test]
fn localhost_is_loopback_and_never_asks_dns() {
    rt::test(|| async {
        let dns = FakeDns::start().await;
        dns.ip("localhost", Ipv4Addr::new(10, 0, 0, 1));
        let port = 8080;
        let both = [
            SocketAddr::new(Ipv6Addr::LOCALHOST.into(), port),
            SocketAddr::new(Ipv4Addr::LOCALHOST.into(), port),
        ];
        // No host table: the loopback addresses.
        let config = quick(vec![dns.addr()]);
        assert_eq!(lookup_ip(&config, "localhost", port).await.unwrap(), both);
        // A table's loopback entries are kept, the other family filled in;
        // other entries are dropped.
        let hosts = host_table(
            "localhost",
            "127.0.0.2 app.localhost\n10.0.0.9 app.localhost\n10.0.0.9 other.localhost\n",
        );
        let config = DnsConfig {
            hosts: Some(hosts),
            lookups: vec![Source::Files, Source::Dns],
            ..quick(vec![dns.addr()])
        };
        assert_eq!(
            lookup_ip(&config, "app.localhost", port).await.unwrap(),
            [
                SocketAddr::new(Ipv6Addr::LOCALHOST.into(), port),
                SocketAddr::new(Ipv4Addr::new(127, 0, 0, 2).into(), port),
            ]
        );
        assert_eq!(
            lookup_ip(&config, "other.localhost", port).await.unwrap(),
            both
        );
        assert!(asked(&dns).is_empty(), "{:?}", asked(&dns));
    });
}

#[test]
fn onion_names_are_never_looked_up() {
    rt::test(|| async {
        let dns = FakeDns::start().await;
        dns.ip("x.onion", Ipv4Addr::new(10, 0, 0, 1));
        let error = lookup_ip(&quick(vec![dns.addr()]), "x.onion", 80)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert!(asked(&dns).is_empty());
    });
}

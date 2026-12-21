use super::*;

fn cidr(s: &str) -> CidrRange {
    let (a, l) = s.split_once('/').unwrap();
    CidrRange::new(a.parse().unwrap(), l.parse().unwrap())
}

fn addr(s: &str) -> SocketAddr {
    s.parse().unwrap()
}

const LOCAL: &str = "10.0.0.1:443";

fn pick(chains: &[FilterChainMatch], remote: &str) -> Option<usize> {
    select(chains, addr(LOCAL), addr(remote))
}

#[test]
fn ranges_are_normalized() {
    assert_eq!(cidr("10.1.2.3/8"), cidr("10.0.0.0/8"));
    assert_eq!(cidr("10.1.2.3/99").prefix_len(), 32);
    assert_eq!(cidr("::1/200").prefix_len(), 128);
    assert_eq!(cidr("1.2.3.4/0"), cidr("9.9.9.9/0"));
    assert_eq!(
        cidr("2001:db8::1/32").addr(),
        "2001:db8::".parse::<IpAddr>().unwrap()
    );
    assert!(cidr("10.0.0.0/8").contains("10.200.0.1".parse().unwrap()));
    assert!(cidr("10.0.0.0/8").contains("::ffff:10.1.1.1".parse().unwrap()));
    assert!(!cidr("10.0.0.0/8").contains("11.0.0.1".parse().unwrap()));
    assert!(!cidr("::/0").contains("1.1.1.1".parse().unwrap()));
    assert!(cidr("0.0.0.0/0").contains("1.1.1.1".parse().unwrap()));
}

#[test]
fn an_empty_match_takes_everything() {
    let chains = [FilterChainMatch::default()];
    assert_eq!(pick(&chains, "192.168.0.1:5000"), Some(0));
    assert_eq!(select(&chains, addr("[::1]:1"), addr("[::1]:2")), Some(0));
}

#[test]
fn criteria_a_server_cannot_see_never_match() {
    let never = [
        FilterChainMatch {
            destination_port: Some(443),
            ..Default::default()
        },
        FilterChainMatch {
            server_names: vec!["a.example".into()],
            ..Default::default()
        },
        FilterChainMatch {
            application_protocols: vec!["h2".into()],
            ..Default::default()
        },
        FilterChainMatch {
            transport_protocol: "tls".into(),
            ..Default::default()
        },
    ];
    for chain in never {
        assert_eq!(
            pick(std::slice::from_ref(&chain), "1.2.3.4:5"),
            None,
            "{chain:?}"
        );
    }
    let raw = FilterChainMatch {
        transport_protocol: "raw_buffer".into(),
        ..Default::default()
    };
    assert_eq!(pick(&[raw], "1.2.3.4:5"), Some(0));
}

#[test]
fn the_longest_destination_prefix_wins() {
    let chains = [
        FilterChainMatch {
            prefix_ranges: vec![cidr("10.0.0.0/8")],
            ..Default::default()
        },
        FilterChainMatch {
            prefix_ranges: vec![cidr("10.0.0.0/24"), cidr("192.168.0.0/16")],
            ..Default::default()
        },
        FilterChainMatch::default(),
    ];
    assert_eq!(pick(&chains, "1.1.1.1:1"), Some(1));
    assert_eq!(
        select(&chains, addr("10.9.0.1:443"), addr("1.1.1.1:1")),
        Some(0)
    );
    assert_eq!(
        select(&chains, addr("172.16.0.1:443"), addr("1.1.1.1:1")),
        Some(2)
    );
}

#[test]
fn a_more_specific_level_first_wins_over_later_ones() {
    // The destination prefix decides before the source type does.
    let chains = [
        FilterChainMatch {
            prefix_ranges: vec![cidr("10.0.0.0/24")],
            ..Default::default()
        },
        FilterChainMatch {
            prefix_ranges: vec![cidr("10.0.0.0/8")],
            source_type: SourceType::External,
            source_ports: vec![5000],
            ..Default::default()
        },
    ];
    assert_eq!(pick(&chains, "8.8.8.8:5000"), Some(0));
}

#[test]
fn a_level_with_no_match_matches_nothing() {
    // Specific at the destination, but the source excludes it: the less
    // specific destination is not tried instead.
    let chains = [
        FilterChainMatch {
            prefix_ranges: vec![cidr("10.0.0.0/24")],
            source_ports: vec![1],
            ..Default::default()
        },
        FilterChainMatch {
            prefix_ranges: vec![cidr("10.0.0.0/8")],
            ..Default::default()
        },
    ];
    assert_eq!(pick(&chains, "8.8.8.8:2"), None);
    assert_eq!(pick(&chains, "8.8.8.8:1"), Some(0));
}

#[test]
fn source_types() {
    let chains = [
        FilterChainMatch {
            source_type: SourceType::SameIpOrLoopback,
            ..Default::default()
        },
        FilterChainMatch {
            source_type: SourceType::External,
            ..Default::default()
        },
    ];
    assert_eq!(pick(&chains, "127.0.0.1:1"), Some(0));
    assert_eq!(pick(&chains, "10.0.0.1:1"), Some(0), "the server's own IP");
    assert_eq!(pick(&chains, "[::ffff:127.0.0.1]:1"), Some(0));
    assert_eq!(pick(&chains, "10.0.0.2:1"), Some(1));
    let any = [FilterChainMatch::default(), chains[1].clone()];
    assert_eq!(pick(&any, "10.0.0.2:1"), Some(1), "specific over ANY");
    assert_eq!(pick(&any, "127.0.0.1:1"), Some(0));
}

#[test]
fn source_prefixes_and_ports() {
    let chains = [
        FilterChainMatch {
            source_prefix_ranges: vec![cidr("192.168.0.0/16")],
            ..Default::default()
        },
        FilterChainMatch {
            source_prefix_ranges: vec![cidr("192.168.1.0/24")],
            ..Default::default()
        },
        FilterChainMatch {
            source_prefix_ranges: vec![cidr("192.168.1.0/24")],
            source_ports: vec![8080],
            ..Default::default()
        },
        FilterChainMatch {
            direct_source_prefix_ranges: vec![cidr("172.16.0.0/12")],
            ..Default::default()
        },
    ];
    assert_eq!(pick(&chains, "192.168.2.1:1"), Some(0));
    assert_eq!(pick(&chains, "192.168.1.1:1"), Some(1));
    assert_eq!(pick(&chains, "192.168.1.1:8080"), Some(2));
    assert_eq!(pick(&chains, "172.16.5.5:1"), Some(3));
    assert_eq!(pick(&chains, "8.8.8.8:1"), None);
}

#[test]
fn duplicates_are_found_in_normal_form() {
    let a = FilterChainMatch {
        prefix_ranges: vec![cidr("10.0.0.0/8"), cidr("192.168.0.0/16")],
        source_ports: vec![1, 2],
        ..Default::default()
    };
    // Shares 192.168/16 with port 2 once normalized.
    let b = FilterChainMatch {
        prefix_ranges: vec![cidr("192.168.7.7/16")],
        source_ports: vec![2, 3],
        ..Default::default()
    };
    assert_eq!(find_duplicate(&[a.clone(), b]), Some((0, 1)));
    let c = FilterChainMatch {
        prefix_ranges: vec![cidr("192.168.0.0/16")],
        source_ports: vec![3],
        ..Default::default()
    };
    assert_eq!(find_duplicate(&[a.clone(), c]), None);
    // A /0 is not the same as no range.
    let any = FilterChainMatch::default();
    let zero = FilterChainMatch {
        prefix_ranges: vec![cidr("0.0.0.0/0")],
        ..Default::default()
    };
    assert_eq!(find_duplicate(&[any.clone(), zero]), None);
    assert_eq!(find_duplicate(&[any.clone(), any.clone()]), Some((0, 1)));
    // Never-matching criteria still count.
    let named = FilterChainMatch {
        server_names: vec!["x".into()],
        ..Default::default()
    };
    assert_eq!(find_duplicate(&[any, named.clone()]), None);
    assert_eq!(find_duplicate(&[named.clone(), named]), Some((0, 1)));
    // Repeats within one chain are fine.
    let twice = FilterChainMatch {
        source_ports: vec![1, 1],
        ..Default::default()
    };
    assert_eq!(find_duplicate(&[twice]), None);
}

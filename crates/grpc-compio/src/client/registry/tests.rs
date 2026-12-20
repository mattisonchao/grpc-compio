use super::*;

fn parts(target: &str) -> Option<(String, String, String)> {
    TargetUri::parse(target).map(|t| {
        (
            t.scheme().to_owned(),
            t.authority().to_owned(),
            t.endpoint().to_owned(),
        )
    })
}

fn owned(s: &str, a: &str, e: &str) -> Option<(String, String, String)> {
    Some((s.into(), a.into(), e.into()))
}

#[test]
fn targets_split_as_the_naming_doc_says() {
    let cases = [
        (
            "dns:///example.com:443",
            owned("dns", "", "example.com:443"),
        ),
        (
            "dns://8.8.8.8/example.com",
            owned("dns", "8.8.8.8", "example.com"),
        ),
        ("dns:example.com", owned("dns", "", "example.com")),
        ("DNS:Example.com", owned("dns", "", "Example.com")),
        ("unix:relative/a.sock", owned("unix", "", "relative/a.sock")),
        ("unix:///tmp/a.sock", owned("unix", "", "tmp/a.sock")),
        (
            "ipv4:10.0.0.1:80,10.0.0.2",
            owned("ipv4", "", "10.0.0.1:80,10.0.0.2"),
        ),
        (
            "passthrough:///10.0.0.1:80",
            owned("passthrough", "", "10.0.0.1:80"),
        ),
        ("scheme://authority", owned("scheme", "authority", "")),
        // No scheme.
        ("/abs/path", None),
        ("1.2.3.4:80", None),
        ("", None),
    ];
    for (target, want) in cases {
        assert_eq!(parts(target), want, "{target}");
    }
    let t = TargetUri::parse("dns:///a:1").unwrap();
    assert_eq!(t.to_string(), "dns:///a:1");
    assert_eq!(TargetUri::parse("unix:a").unwrap().to_string(), "unix:a");
}

#[test]
fn host_and_port() {
    let cases = [
        ("example.com:8080", Some(("example.com", 8080))),
        ("example.com", Some(("example.com", DEFAULT_PORT))),
        ("10.0.0.1", Some(("10.0.0.1", DEFAULT_PORT))),
        ("[::1]:50051", Some(("::1", 50051))),
        ("[::1]", Some(("::1", DEFAULT_PORT))),
        ("::1", Some(("::1", DEFAULT_PORT))),
        ("fe80::1:2", Some(("fe80::1:2", DEFAULT_PORT))),
        ("host:notaport", None),
        ("[::1]x", None),
        (":80", None),
        ("", None),
    ];
    for (input, want) in cases {
        assert_eq!(host_port(input), want, "{input}");
    }
}

/// The first list of addresses `resolution`'s resolver gives.
async fn addresses(resolution: Resolution) -> Vec<SocketAddr> {
    let Resolution::Resolver(mut resolver) = resolution else {
        panic!("not a resolver: {resolution:?}");
    };
    let update = NameResolver::next(&mut resolver).await.unwrap();
    update
        .endpoints
        .into_iter()
        .flat_map(|endpoint| endpoint.addresses)
        .collect()
}

fn addr(s: &str) -> SocketAddr {
    s.parse().unwrap()
}

#[test]
fn standard_schemes() {
    crate::rt::test(|| async {
        let registry = ResolverRegistry::new();
        let (_, r) = registry.build("ipv4:10.0.0.1:80,10.0.0.2").unwrap();
        assert_eq!(
            addresses(r).await,
            [addr("10.0.0.1:80"), addr("10.0.0.2:443")]
        );
        let (_, r) = registry.build("ipv6:[::1]:80,::2").unwrap();
        assert_eq!(addresses(r).await, [addr("[::1]:80"), addr("[::2]:443")]);
        let (_, r) = registry.build("passthrough:///127.0.0.1:9").unwrap();
        assert_eq!(addresses(r).await, [addr("127.0.0.1:9")]);
        let (_, r) = registry.build("dns:///127.0.0.1:7").unwrap();
        assert_eq!(addresses(r).await, [addr("127.0.0.1:7")]);

        let (_, r) = registry.build("unix:rel/a.sock").unwrap();
        assert!(matches!(r, Resolution::Unix(p) if p == "unix:rel/a.sock"));
        let (_, r) = registry.build("unix:///tmp/a.sock").unwrap();
        assert!(matches!(r, Resolution::Unix(p) if p == "unix:///tmp/a.sock"));
        let (_, r) = registry.build("unix-abstract:grpc@test").unwrap();
        assert!(matches!(&r, Resolution::UnixAbstract(n) if n == b"grpc@test"));
        assert_eq!(format!("{r:?}"), "UnixAbstract(\"grpc@test\")");
        let (_, r) = registry.build("vsock:3:50051").unwrap();
        assert!(matches!(
            r,
            Resolution::Vsock {
                cid: 3,
                port: 50051
            }
        ));
        assert_eq!(format!("{r:?}"), "Vsock { cid: 3, port: 50051 }");

        for bad in [
            "ipv4:10.0.0.1:x",
            "ipv4:::1",
            "ipv6:10.0.0.1",
            "ipv4:",
            "ipv4://host/10.0.0.1",
            "unix:",
            "unix://host/a",
            "unix-abstract:",
            "unix-abstract://host/a",
            "vsock:3",
            "vsock:x:1",
            "vsock:3:99999999999",
            "vsock://host/3:1",
            #[cfg(not(feature = "dns-records"))]
            "dns://8.8.8.8/example.com",
            "dns:///host:notaport",
            "dns://8.8.8.8/host:notaport",
            #[cfg(feature = "dns-records")]
            "dns://dns.example/example.com",
            #[cfg(feature = "dns-records")]
            "dns://8.8.8.8:x/example.com",
        ] {
            assert!(registry.build(bad).is_err(), "{bad}");
        }
    });
}

#[test]
fn unknown_or_missing_schemes_take_the_default() {
    let mut registry = ResolverRegistry::new();
    let t = registry.target("localhost:50051");
    assert_eq!((t.scheme(), t.endpoint()), ("dns", "localhost:50051"));
    assert_eq!(t.to_string(), "dns:///localhost:50051");
    let t = registry.target("10.0.0.1:80");
    assert_eq!((t.scheme(), t.endpoint()), ("dns", "10.0.0.1:80"));
    let t = registry.target("nosuch:thing");
    assert_eq!((t.scheme(), t.endpoint()), ("dns", "nosuch:thing"));

    registry.set_default_scheme("passthrough").unwrap();
    assert_eq!(registry.target("10.0.0.1:80").scheme(), "passthrough");
    assert!(registry.set_default_scheme("nosuch").is_err());
    assert!(registry.has_scheme("IPV4"));
    assert!(format!("{registry:?}").contains("\"unix\""));
}

#[test]
fn custom_schemes() {
    struct Fixed;
    impl ResolverBuilder for Fixed {
        fn scheme(&self) -> &str {
            "Fixed"
        }
        fn build(&self, target: &TargetUri) -> Result<Resolution, Error> {
            let port = target
                .endpoint()
                .parse()
                .map_err(|_| invalid(target, "port"))?;
            Ok(Resolution::Resolver(BoxResolver::new(StaticResolver::new(
                [SocketAddr::new([10, 9, 8, 7].into(), port)],
            ))))
        }
    }
    crate::rt::test(|| async {
        let mut registry = ResolverRegistry::new();
        assert_eq!(registry.target("fixed:5").scheme(), "dns");
        registry.register(Fixed);
        let (target, r) = registry.build("fixed:5").unwrap();
        assert_eq!(target.scheme(), "fixed");
        assert_eq!(addresses(r).await, [addr("10.9.8.7:5")]);
    });
}

#[cfg(feature = "dns-records")]
#[test]
fn a_dns_authority_is_an_ip_and_maybe_a_port() {
    let server = |s: &str| super::dns_server(s);
    assert_eq!(server("8.8.8.8"), Some(addr("8.8.8.8:53")));
    assert_eq!(server("8.8.8.8:5353"), Some(addr("8.8.8.8:5353")));
    assert_eq!(server("::1"), Some(addr("[::1]:53")));
    assert_eq!(server("[::1]"), Some(addr("[::1]:53")));
    assert_eq!(server("[::1]:5353"), Some(addr("[::1]:5353")));
    assert_eq!(server("dns.example"), None);
    assert_eq!(server("8.8.8.8:x"), None);
    let registry = ResolverRegistry::new();
    assert!(registry.build("dns://8.8.8.8/example.com").is_ok());
    assert!(registry.build("dns://[::1]:5353/example.com:80").is_ok());
}

/// A resolution shows what it is, without the resolver it holds.
#[test]
fn resolutions_and_boxed_resolvers_debug() {
    crate::rt::test(|| async {
        let registry = ResolverRegistry::default();
        let (_, unix) = registry.build("unix:rel/a.sock").unwrap();
        assert_eq!(format!("{unix:?}"), r#"Unix("unix:rel/a.sock")"#);
        let (_, resolver) = registry.build("ipv4:10.0.0.1:80").unwrap();
        assert_eq!(format!("{resolver:?}"), "Resolver(..)");
        let Resolution::Resolver(boxed) = resolver else {
            panic!("not a resolver");
        };
        assert_eq!(format!("{boxed:?}"), "BoxResolver(..)");
    });
}

/// Asking a boxed resolver to resolve again asks the one inside.
#[test]
fn a_boxed_resolver_passes_resolve_now_on() {
    crate::rt::test(|| async {
        let manual = super::super::resolver::ManualResolver::new();
        let mut boxed = BoxResolver::new(manual.clone());
        boxed.resolve_now();
        boxed.resolve_now();
        assert_eq!(manual.resolve_now_count(), 2);
    });
}

/// A target whose first address isn't `host[:port]` is its own authority.
#[test]
fn the_authority_of_a_target_without_a_host_port_is_its_first_address() {
    let cases = [
        ("dns:///example.com:8080,other:1", "example.com:8080"),
        ("ipv6:[::1]:50051", "[::1]:50051"),
        ("dns:///host:notaport", "host:notaport"),
        ("dns:///[::1]x,10.0.0.1", "[::1]x"),
    ];
    for (target, want) in cases {
        let parsed = TargetUri::parse(target).unwrap();
        assert_eq!(authority_of(&parsed), want, "{target}");
    }
}

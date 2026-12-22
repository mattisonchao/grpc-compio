use super::*;

#[test]
fn tarpit_pauses_span_cpps_range() {
    assert_eq!(tarpit_pause(0), TARPIT_MIN);
    let longest = tarpit_pause(u64::MAX);
    assert!(longest <= TARPIT_MAX && longest > Duration::from_millis(999));
    // Log-uniform: the middle draw is the geometric mean, about 316 ms.
    let middle = tarpit_pause(1 << 63).as_millis();
    assert!((315..=317).contains(&middle), "{middle}");
}

#[test]
fn routes_by_service_name() {
    struct Echo;
    impl Service for Echo {
        async fn call(&self, _call: Call) -> Status {
            Status::ok("")
        }
    }
    let mut routes = SlotRoutes::default();
    routes.services.insert("pkg.Echo", Rc::new(Echo));
    assert!(routes.route(None, "/pkg.Echo/Say").is_some());
    assert!(routes.route(None, "/pkg.Echo/").is_some());
    assert!(routes.route(None, "/pkg.Other/Say").is_none());
    assert!(routes.route(None, "pkg.Echo/Say").is_none());
    assert!(routes.route(None, "/x").is_none());
    assert_eq!(service_name("/pkg.Echo/Say"), "pkg.Echo");
    assert_eq!(service_name("/x"), "/x");

    // A fallback takes what no service does, malformed paths included.
    let echo: Rc<dyn DynService> = Rc::new(Echo);
    routes.fallback = Some(echo.clone());
    assert!(!Rc::ptr_eq(
        routes.route(None, "/pkg.Echo/Say").unwrap(),
        &echo
    ));
    assert!(Rc::ptr_eq(
        routes.route(None, "/pkg.Other/Say").unwrap(),
        &echo
    ));
    assert!(Rc::ptr_eq(routes.route(None, "/x").unwrap(), &echo));
}

#[test]
fn routes_by_host_before_the_host_less_services() {
    struct Echo;
    impl Service for Echo {
        async fn call(&self, _call: Call) -> Status {
            Status::ok("")
        }
    }
    let mut routes = SlotRoutes::default();
    let any: Rc<dyn DynService> = Rc::new(Echo);
    let beta: Rc<dyn DynService> = Rc::new(Echo);
    routes.services.insert("pkg.Echo", any.clone());
    routes
        .hosts
        .entry("beta.example:443".into())
        .or_default()
        .insert("pkg.Echo", beta.clone());
    let at = |authority, path| routes.route(authority, path).cloned();
    assert!(Rc::ptr_eq(
        &at(Some("beta.example:443"), "/pkg.Echo/Say").unwrap(),
        &beta
    ));
    // Exactly the authority: another port, or none, is another host.
    assert!(Rc::ptr_eq(
        &at(Some("beta.example"), "/pkg.Echo/Say").unwrap(),
        &any
    ));
    assert!(Rc::ptr_eq(&at(None, "/pkg.Echo/Say").unwrap(), &any));
    // The host has no such service: the host-less one, if any.
    assert!(at(Some("beta.example:443"), "/pkg.Other/Say").is_none());
    assert!(at(Some("beta.example:443"), "/x").is_none());
    routes.services.clear();
    let at = |authority, path| routes.route(authority, path).cloned();
    assert!(at(Some("other.example"), "/pkg.Echo/Say").is_none());
    assert!(Rc::ptr_eq(
        &at(Some("beta.example:443"), "/pkg.Echo/Say").unwrap(),
        &beta
    ));
}

#[test]
fn keepalive_pings_default_to_two_hours_and_twenty_seconds() {
    let server = Server::builder();
    assert_eq!(
        server.config.keepalive_interval,
        Some(Duration::from_secs(2 * 60 * 60))
    );
    assert_eq!(server.config.keepalive_timeout, Duration::from_secs(20));
    let off = Server::builder().http2_keepalive_interval(None);
    assert_eq!(off.config.keepalive_interval, None);
}

#[test]
fn optional_settings_take_none_for_the_default() {
    let server = Server::builder()
        .http2_keepalive_timeout(Duration::from_secs(1))
        .http2_keepalive_timeout(None)
        .handshake_timeout(Some(Duration::from_secs(1)))
        .handshake_timeout(None)
        .timeout(Duration::from_secs(1))
        .timeout(None);
    assert_eq!(server.config.keepalive_timeout, DEFAULT_KEEPALIVE_TIMEOUT);
    assert_eq!(server.config.handshake_timeout, DEFAULT_HANDSHAKE_TIMEOUT);
    assert_eq!(server.config.timeout, None);
}

#[test]
fn an_optional_service_is_added_only_when_some() {
    struct Echo;
    impl NamedService for Echo {
        const NAME: &'static str = "pkg.Echo";
    }
    impl Service for Echo {
        async fn call(&self, _call: Call) -> Status {
            Status::ok("")
        }
    }
    let none = Server::builder().add_optional_service(None::<Echo>);
    assert!(none.routes.services.is_empty());
    let some = none.add_optional_service(Some(Echo));
    assert!(some.routes.services.contains_key("pkg.Echo"));
    let hosted = some
        .add_service_for_host("b.example", Echo)
        .add_service_for_host("a.example", Echo);
    let debug = format!("{hosted:?}");
    assert!(
        debug.contains(r#"hosts: [("a.example", ["pkg.Echo"]), ("b.example", ["pkg.Echo"])]"#),
        "{debug}"
    );
}

/// `None` keeps the default HTTP/2 windows.
#[test]
fn windows_take_none_for_the_default() {
    let server = Server::builder()
        .initial_stream_window_size(7)
        .initial_stream_window_size(None)
        .initial_connection_window_size(9)
        .initial_connection_window_size(None);
    assert_eq!(server.config.initial_stream_window_size, 7);
    assert_eq!(server.config.initial_connection_window_size, 9);
}

/// HTTP/3 steering is on by default and can be turned off.
#[cfg(feature = "http3")]
#[test]
fn http3_steering_can_be_turned_off() {
    assert!(Server::builder().config.http3_steering);
    assert!(
        !Server::builder()
            .http3_steering(false)
            .config
            .http3_steering
    );
}

/// A server and its router print their settings: the gate and filter by
/// name, the slot it serves, its services by name, sorted.
#[test]
fn servers_and_routers_print_their_settings() {
    struct Echo;
    impl Service for Echo {
        async fn call(&self, _call: Call) -> Status {
            Status::ok("")
        }
    }
    let slot = crate::routing::Slot::group(2).nth(1).unwrap();
    let mut server = Server::builder()
        .connection_gate(|_: &super::super::IncomingConnection| super::super::Admission::serve())
        .call_filter(|_: &super::super::IncomingCall<'_>| Ok(()))
        .slot(&slot);
    let printed = format!("{server:?}");
    assert!(printed.contains("ConnectionGate"), "{printed}");
    assert!(printed.contains("CallFilter"), "{printed}");
    assert!(printed.contains("slots: Some(2)"), "{printed}");
    let router = server
        .add_service_named("pkg.B", Echo)
        .add_service_named("pkg.A", Echo)
        .fallback(Echo);
    let printed = format!("{router:?}");
    assert!(
        printed.contains(r#"services: ["pkg.A", "pkg.B"]"#),
        "{printed}"
    );
    assert!(printed.contains("fallback: true"), "{printed}");
}

/// A panic kept before the slot polls is resumed on its first poll.
#[test]
#[should_panic(expected = "kept")]
fn a_panic_kept_before_the_first_poll_is_resumed() {
    let slot = PanicSlot::default();
    slot.put(Box::new("kept"));
    slot.resume(&mut std::task::Context::from_waker(std::task::Waker::noop()));
}

/// `listen` and `http3` reach the router, for `PerSlot` to read.
#[test]
fn listen_and_http3_reach_the_router() {
    struct Probe;
    impl Service for Probe {
        async fn call(&self, _call: Call) -> Status {
            Status::ok("")
        }
    }
    let addr: std::net::SocketAddr = "127.0.0.1:5000".parse().unwrap();
    let router = Server::builder().listen(addr).fallback(Probe);
    assert_eq!(router.listen_addr(), Some(addr));
    assert_eq!(Server::builder().fallback(Probe).listen_addr(), None);
    #[cfg(feature = "http3")]
    {
        assert!(!Server::builder().fallback(Probe).http3_enabled());
        assert!(
            Server::builder()
                .http3(true)
                .fallback(Probe)
                .http3_enabled()
        );
    }
}

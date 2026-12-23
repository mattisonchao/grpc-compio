use super::*;

#[test]
fn no_template_no_server() {
    rt::test(|| async {
        let bootstrap = Bootstrap::from_json(
            r#"{"xds_servers": [{"server_uri": "127.0.0.1:1", "channel_creds": [{"type": "insecure"}]}], "node": {"id": "n"}}"#,
        )
        .unwrap();
        let xds = XdsServer::new(XdsClient::new(bootstrap));
        let mut server = xds.configure(Server::builder());
        let router = server.add_service(Svc);
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let err = xds
            .serve_with_listener(router, listener, std::future::ready(()))
            .await
            .unwrap_err();
        assert!(matches!(err, XdsServerError::NoListenerTemplate), "{err}");
        let _: Option<Error> = None;
    });
}

#[test]
fn listener_names_bracket_ipv6() {
    assert_eq!(
        listener_name(TEMPLATE, "0.0.0.0:50051".parse().unwrap()),
        "grpc/server?xds.resource.listening_address=0.0.0.0:50051"
    );
    assert_eq!(
        listener_name(TEMPLATE, "[::]:50051".parse().unwrap()),
        "grpc/server?xds.resource.listening_address=[::]:50051"
    );
    // Every %s, and a template without one is the name.
    assert_eq!(
        listener_name("%s/%s", "1.2.3.4:5".parse().unwrap()),
        "1.2.3.4:5/1.2.3.4:5"
    );
    assert_eq!(
        listener_name("fixed", "1.2.3.4:5".parse().unwrap()),
        "fixed"
    );
}

// gRFC A57: losing the management server is not a reason to stop serving.
// A server with a listener keeps serving with it while every stream to the
// management server fails, for longer than the does-not-exist timeout; a
// server that never got one does not serve, and says why.
#[test]
fn serving_continues_while_the_management_server_is_unreachable() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        let fake = Fake::serving(store.clone()).await;
        let gate = Gate::start(fake.addr(), GateMode::Pass).await;
        let server = start_at(gate.addr(), "", |x| x).await;
        set_listener(&store, &server.name, simple(server.addr));
        server.serving().await;

        gate.set(GateMode::Refuse);
        gate.cut();
        rt::sleep(5 * DNE).await;
        assert_eq!(server.status(), Some(ServingStatus::Serving));
        assert_eq!(
            call(&channel(server.addr), "/test.Svc/Get").await.unwrap(),
            7
        );

        let cold = start_at(gate.addr(), "", |x| x).await;
        cold.wait_for(
            |s| matches!(s, ServingStatus::NotServing(why) if why.contains("xDS stream failed")),
        )
        .await;
        assert_eq!(
            code(&channel(cold.addr), "/test.Svc/Get").await,
            Code::Unavailable
        );

        drop(gate);
        cold.shutdown().await;
        server.shutdown().await;
        fake.shutdown().await;
    });
}

/// Inline routes serving every path.
fn serve_all() -> hcm_pb::HttpConnectionManager {
    hcm_inline(route_config("rc", vec![serve_prefix("/")]), vec![router()])
}

/// A server listener for `addr`, validated, with only `chains`.
fn validated(
    addr: SocketAddr,
    chains: Vec<listener_pb::FilterChain>,
    default: Option<listener_pb::FilterChain>,
) -> ServerListener {
    let l = server_listener(
        "l",
        &addr.ip().to_string(),
        u32::from(addr.port()),
        chains,
        default,
    );
    crate::server::listener::validate(l, &Default::default()).unwrap()
}

/// Connections handed over by a pipe, with or without their addresses: no
/// chain matches a connection the server knows no address of, so it is
/// refused; and none matches when no chain takes the peer and there is no
/// default chain.
#[test]
fn connections_no_chain_takes_are_refused() {
    use grpc_compio::client::ConnectTarget;
    use grpc_compio::server::Accepted;
    use listener_pb::filter_chain_match::ConnectionSourceType;
    rt::test(|| async {
        let local: SocketAddr = "127.0.0.1:443".parse().unwrap();
        let peer: SocketAddr = "127.0.0.1:5000".parse().unwrap();
        // The management server is never asked: the listener is published
        // directly.
        let xds = XdsServer::new(XdsClient::new(bootstrap(
            "127.0.0.1:1".parse().unwrap(),
            "",
        )));
        let inner = xds.inner.clone();
        inner.publish(Some(&validated(
            local,
            vec![],
            Some(chain("d", None, &serve_all())),
        )));
        let mut server = xds.configure(Server::builder());
        let routed = server.add_service(Svc);
        let (listener, acceptor) = Listener::external();
        let stop = Rc::new(crate::testing::Queue::<()>::default());
        let signal = {
            let stop = stop.clone();
            async move {
                poll_fn(|cx| stop.poll_pop(cx)).await;
            }
        };
        let serving = rt::spawn(routed.listener(listener).serve_with_shutdown(signal));
        let pipe = |addresses: bool| {
            let acceptor = acceptor.clone();
            Endpoint::from_static("http://pipe.test").connect_with_connector_lazy(
                move |_: ConnectTarget| {
                    let acceptor = acceptor.clone();
                    async move {
                        let (client, server) = tokio::io::duplex(64 * 1024);
                        let mut accepted = Accepted::new(server);
                        if addresses {
                            accepted = accepted.with_local_addr(local).with_remote_addr(peer);
                        }
                        acceptor
                            .hand_over(accepted)
                            .map_err(|_| std::io::Error::other("the server is gone"))?;
                        Ok(client)
                    }
                },
            )
        };
        assert_eq!(code(&pipe(false), "/test.Svc/Get").await, Code::Unavailable);
        assert_eq!(code(&pipe(true), "/test.Svc/Get").await, Code::Ok);
        // Only external peers have a chain now, and there is no default.
        inner.publish(Some(&validated(
            local,
            vec![chain(
                "external",
                Some(listener_pb::FilterChainMatch {
                    source_type: ConnectionSourceType::External as i32,
                    ..Default::default()
                }),
                &serve_all(),
            )],
            None,
        )));
        assert_eq!(code(&pipe(true), "/test.Svc/Get").await, Code::Unavailable);
        stop.close();
        let _ = rt::timeout(WAIT, serving).await;
    });
}

/// The server's `Debug` says whether it serves.
#[test]
fn debug_says_whether_it_serves() {
    rt::test(|| async {
        let xds = XdsServer::new(XdsClient::new(bootstrap(
            "127.0.0.1:1".parse().unwrap(),
            "",
        )));
        assert!(format!("{xds:?}").contains("serving: false"), "{xds:?}");
        let local: SocketAddr = "127.0.0.1:443".parse().unwrap();
        xds.inner.publish(Some(&validated(
            local,
            vec![],
            Some(chain("d", None, &serve_all())),
        )));
        assert!(format!("{xds:?}").contains("serving: true"), "{xds:?}");
        xds.inner.publish(None);
        assert!(format!("{xds:?}").contains("serving: false"), "{xds:?}");
    });
}

/// Without a status callback, serving changes are only logged.
#[test]
fn without_a_callback_statuses_are_logged() {
    rt::test(|| async {
        let xds = XdsServer::new(XdsClient::new(bootstrap(
            "127.0.0.1:1".parse().unwrap(),
            "",
        )));
        xds.inner.status("l", &ServingStatus::Serving);
        xds.inner
            .status("l", &ServingStatus::NotServing("no listener".into()));
        assert!(xds.inner.active.borrow().is_none());
    });
}

/// Routes the client rejects: before any valid ones, the server serves and
/// fails their calls; after, it keeps the routes it had.
#[test]
fn rejected_routes_keep_the_last_good_ones() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        let fake = Fake::serving(store.clone()).await;
        let server = start(&fake, "", |x| x).await;
        let l = server_listener(
            "x",
            "127.0.0.1",
            u32::from(server.addr.port()),
            vec![],
            Some(chain("default", None, &hcm_rds("routes", vec![router()]))),
        );
        let rds = |route: route_pb::Route| {
            any(
                "envoy.config.route.v3.RouteConfiguration",
                &route_config("routes", vec![route]),
            )
        };
        // A route with no action is invalid.
        let mut invalid = serve_prefix("/");
        invalid.action = None;
        store.set(
            ResourceType::RouteConfiguration,
            "routes",
            rds(invalid.clone()),
        );
        set_listener(&store, &server.name, l);
        server.serving().await;
        let c = channel(server.addr);
        let status = call(&c, "/test.Svc/A").await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert!(status.message().contains("no action"), "{status:?}");
        store.set(
            ResourceType::RouteConfiguration,
            "routes",
            rds(serve_prefix("/")),
        );
        until_code(server.addr, "/test.Svc/A", Code::Ok).await;
        // Rejected again: the good routes stay.
        store.set(ResourceType::RouteConfiguration, "routes", rds(invalid));
        rt::sleep(Duration::from_millis(200)).await;
        assert_eq!(code(&c, "/test.Svc/A").await, Code::Ok);
        assert_eq!(server.status(), Some(ServingStatus::Serving));
        server.shutdown().await;
        fake.shutdown().await;
    });
}

/// A listener with no TCP address can't be an xDS server's.
#[test]
fn an_xds_server_needs_a_tcp_listener() {
    rt::test(|| async {
        let xds = XdsServer::new(XdsClient::new(bootstrap(
            "127.0.0.1:1".parse().unwrap(),
            "",
        )));
        let mut server = xds.configure(Server::builder());
        let routed = server.add_service(Svc);
        let (listener, _acceptor) = Listener::external();
        let err = xds
            .serve_with_listener(routed, listener, std::future::ready(()))
            .await
            .unwrap_err();
        assert!(matches!(err, XdsServerError::NotTcp(_)), "{err}");
    });
}

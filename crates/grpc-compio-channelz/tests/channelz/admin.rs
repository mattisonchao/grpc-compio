use super::*;

/// Another admin service joins channelz on the same server.
#[test]
fn admin_services_take_extra_services() {
    use grpc_compio::server::{Call, NamedService, Service};
    use grpc_compio::{Response, Status};
    use grpc_compio_channelz::admin::AdminServices;

    struct Extra;

    impl NamedService for Extra {
        const NAME: &'static str = "test.Extra";
    }

    impl Service for Extra {
        async fn call(&self, call: Call) -> Status {
            grpc_compio::server::Grpc::new(grpc_compio::codec::ProstCodec::<
                GetServersRequest,
                GetServersRequest,
            >::default())
            .unary(
                call,
                |req| async move { Ok(Response::new(req.into_inner())) },
            )
            .await
        }
    }

    rt::test(|| async {
        let channelz = Channelz::new();
        let admin = AdminServices::new(&channelz).add_service(Extra);
        assert_eq!(admin.names(), ["grpc.channelz.v1.Channelz", "test.Extra"]);
        let server = start(admin.add_to(Server::builder())).await;
        let channel = Endpoint::from_shared(server.target())
            .unwrap()
            .connect_lazy();
        let grpc = grpc_compio::client::Grpc::new(channel.clone());
        let echoed = grpc
            .unary(
                Request::new(servers_from(7, 0)),
                "/test.Extra/Echo",
                grpc_compio::codec::ProstCodec::<GetServersRequest, GetServersRequest>::default(),
            )
            .await
            .unwrap();
        assert_eq!(echoed.into_inner().start_server_id, 7);
        // Channelz is served and counts the extra service's call too.
        let servers = ChannelzClient::new(channel)
            .get_servers(servers_from(0, 0))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(servers.server[0].data.as_ref().unwrap().calls_succeeded, 1);
        server.shutdown().await;
    });
}

/// Negative ids are never found; states, severities, nested channels and
/// IPv6 addresses that the live tests don't produce map onto the wire.
#[test]
fn hand_registered_nodes_map_onto_the_wire() {
    use grpc_compio::channelz::Severity;
    use pb::channel_connectivity_state::State;
    use pb::channel_trace_event::Severity as Wire;

    rt::test(|| async {
        let channelz = Channelz::new();
        let server = start_admin(&channelz).await;
        let client = server.client(&channelz);

        let err = client
            .get_channel(GetChannelRequest { channel_id: -1 })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let err = client
            .get_subchannel(GetSubchannelRequest { subchannel_id: -1 })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let err = client
            .get_socket(GetSocketRequest {
                socket_id: -1,
                summary: false,
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);

        let parent = channelz.channel("dns:///parent");
        parent.set_state(ConnectivityState::Idle);
        parent.trace(Severity::Error, "resolver failed");
        let nested = parent.channel("dns:///nested");
        nested.set_state(ConnectivityState::Shutdown);
        let local: SocketAddr = "[::1]:4000".parse().unwrap();
        let remote: SocketAddr = "[::1]:5000".parse().unwrap();
        let socket = parent.socket(Some(local), Some(remote));

        let channel_id = i64::try_from(parent.id()).unwrap();
        let found = client
            .get_channel(GetChannelRequest { channel_id })
            .await
            .unwrap()
            .into_inner()
            .channel
            .unwrap();
        let data = found.data.unwrap();
        assert_eq!(data.state.unwrap().state(), State::Idle);
        let events = data.trace.unwrap().events;
        assert!(
            events
                .iter()
                .any(|e| e.description == "resolver failed" && e.severity() == Wire::CtError),
            "{events:?}"
        );
        let nested_id = i64::try_from(nested.id()).unwrap();
        assert!(
            events.iter().any(|e| matches!(
                &e.child_ref,
                Some(pb::channel_trace_event::ChildRef::ChannelRef(r)) if r.channel_id == nested_id
            )),
            "{events:?}"
        );
        assert_eq!(found.channel_ref.len(), 1);

        let found = client
            .get_channel(GetChannelRequest {
                channel_id: nested_id,
            })
            .await
            .unwrap()
            .into_inner()
            .channel
            .unwrap();
        assert_eq!(found.data.unwrap().state.unwrap().state(), State::Shutdown);

        let found = client
            .get_socket(GetSocketRequest {
                socket_id: i64::try_from(socket.id()).unwrap(),
                summary: false,
            })
            .await
            .unwrap()
            .into_inner()
            .socket
            .unwrap();
        assert_eq!(address(found.local.as_ref()), Some(local));
        assert_eq!(address(found.remote.as_ref()), Some(remote));

        server.shutdown().await;
    });
}

#[test]
fn admin_services_format_their_names() {
    use grpc_compio::server::{Call, NamedService, Service};
    use grpc_compio_channelz::admin::AdminServices;

    struct Extra;

    impl NamedService for Extra {
        const NAME: &'static str = "test.Extra";
    }

    impl Service for Extra {
        async fn call(&self, _call: Call) -> grpc_compio::Status {
            grpc_compio::Status::ok("")
        }
    }

    rt::test(|| async {
        let channelz = Channelz::new();
        let admin = AdminServices::new(&channelz).add_service(Extra);
        let debug = format!("{admin:?}");
        assert!(debug.starts_with("AdminServices"), "{debug}");
        assert!(debug.contains("\"test.Extra\""), "{debug}");
    });
}

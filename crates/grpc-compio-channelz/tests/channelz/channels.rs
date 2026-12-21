use super::*;

/// A channelz client on a channel that reports itself to `channelz`
/// through its endpoint.
fn reporting_client(server: &Running, channelz: &Channelz) -> ChannelzClient<Channel> {
    let endpoint = Endpoint::from_shared(server.target())
        .unwrap()
        .channelz(channelz);
    ChannelzClient::new(endpoint.connect_lazy())
}

#[test]
fn a_reporting_channel_shows_its_subchannel_and_connection() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = start_admin(&channelz).await;
        let client = reporting_client(&server, &channelz);

        // The first call starts the channel, which registers then.
        client
            .get_servers(servers_from(0, 0))
            .await
            .unwrap()
            .into_inner();
        let top = client
            .get_top_channels(GetTopChannelsRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(top.channel.len(), 1);
        let channel = &top.channel[0];
        let data = channel.data.as_ref().unwrap();
        assert!(data.target.starts_with(&server.target()), "{}", data.target);
        assert_eq!(
            data.state.as_ref().unwrap().state(),
            pb::channel_connectivity_state::State::Ready
        );
        assert_eq!((data.calls_started, data.calls_succeeded), (2, 1));
        let trace = data.trace.as_ref().unwrap();
        let events: Vec<&str> = trace
            .events
            .iter()
            .map(|e| e.description.as_str())
            .collect();
        assert_eq!(events[0], "Channel created");
        assert!(events.contains(&"Child subchannel created"), "{events:?}");
        assert!(
            events.contains(&"Connectivity state changed to READY"),
            "{events:?}"
        );
        assert_eq!(channel.subchannel_ref.len(), 1);

        let subchannel_id = channel.subchannel_ref[0].subchannel_id;
        let sub = client
            .get_subchannel(GetSubchannelRequest { subchannel_id })
            .await
            .unwrap()
            .into_inner()
            .subchannel
            .unwrap();
        let data = sub.data.unwrap();
        assert_eq!(
            data.state.unwrap().state(),
            pb::channel_connectivity_state::State::Ready
        );
        assert_eq!((data.calls_started, data.calls_succeeded), (3, 2));
        assert_eq!(sub.socket_ref.len(), 1);

        let socket = client
            .get_socket(GetSocketRequest {
                socket_id: sub.socket_ref[0].socket_id,
                summary: false,
            })
            .await
            .unwrap()
            .into_inner()
            .socket
            .unwrap();
        assert_eq!(address(socket.remote.as_ref()), Some(server.addr));
        assert!(address(socket.local.as_ref()).is_some());
        let data = socket.data.unwrap();
        // Three calls ended; this one is open, its request sent.
        assert_eq!(data.streams_started, 4);
        assert_eq!(data.streams_succeeded, 3);
        assert_eq!(data.messages_sent, 4);
        assert_eq!(data.messages_received, 3);
        assert!(data.last_local_stream_created_timestamp.is_some());
        assert!(data.last_message_received_timestamp.is_some());
        assert!(socket.security.is_none());

        server.shutdown().await;
    });
}

#[test]
fn a_failed_call_counts_on_channel_subchannel_and_socket() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = start_admin(&channelz).await;
        let client = reporting_client(&server, &channelz);
        let err = client
            .get_server(GetServerRequest { server_id: 424242 })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let top = channelz.top_channels(0, 0).await;
        let channel = &top.items[0];
        assert_eq!((channel.calls.started, channel.calls.failed), (1, 1));
        let sub = channelz
            .subchannel_info(channel.subchannels[0].id)
            .await
            .unwrap();
        assert_eq!((sub.calls.started, sub.calls.failed), (1, 1));
        // The stream itself ended normally (the server's trailers carry the
        // NOT_FOUND): the socket counts it as succeeded, as gRPC C++ does
        // (#206).
        let socket = channelz.socket_info(sub.sockets[0].id).await.unwrap();
        assert_eq!(
            (
                socket.stats.streams_started,
                socket.stats.streams_succeeded,
                socket.stats.streams_failed
            ),
            (1, 1, 0)
        );
        server.shutdown().await;
    });
}

#[test]
fn a_dead_address_traces_the_failure() {
    rt::test(|| async {
        let channelz = Channelz::new();
        // Nothing listens there (a freed port could be another test's
        // server by the time the channel dials, #188).
        let addr = rt::nothing_listens();
        let endpoint = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_timeout(std::time::Duration::from_millis(200))
            .channelz(&channelz);
        let channel = endpoint.connect_lazy();
        assert!(channel.ready().await.is_err());

        let top = channelz.top_channels(0, 0).await;
        let channel_info = &top.items[0];
        assert_eq!(channel_info.state, ConnectivityState::TransientFailure);
        let sub = channelz
            .subchannel_info(channel_info.subchannels[0].id)
            .await
            .unwrap();
        assert_eq!(sub.state, ConnectivityState::TransientFailure);
        assert!(sub.sockets.is_empty());
        assert!(
            sub.trace
                .events
                .iter()
                .any(|e| e.description.starts_with("Connection failed")),
            "{:?}",
            sub.trace.events
        );
        drop(channel);
    });
}

#[test]
fn a_server_counts_the_keepalives_it_sends() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = start(add_admin_services(
            Server::builder().http2_keepalive_interval(std::time::Duration::from_millis(50)),
            &channelz,
        ))
        .await;
        let client = server.client(&channelz);
        let servers = client
            .get_servers(servers_from(0, 0))
            .await
            .unwrap()
            .into_inner();
        let server_id = servers.server[0].r#ref.as_ref().unwrap().server_id;
        rt::sleep(std::time::Duration::from_millis(300)).await;
        let sockets = channelz
            .server_sockets(u64::try_from(server_id).unwrap(), 0, 0)
            .unwrap();
        let socket = channelz.socket_info(sockets.items[0].id).await.unwrap();
        assert!(socket.stats.keepalives_sent >= 1, "{:?}", socket.stats);
        server.shutdown().await;
    });
}

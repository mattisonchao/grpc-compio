//! The registry, pagination and the core-local answers, without a server.

use super::*;

#[test]
fn ids_are_stable_and_increasing() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = channelz.server("s");
        let a = channelz.channel("a");
        let b = channelz.channel("b");
        assert!(server.id() >= 1);
        assert!(server.id() < a.id() && a.id() < b.id());
        let id = a.id();
        drop(a);
        let c = channelz.channel("c");
        assert!(c.id() > b.id(), "ids are never reused");
        assert!(channelz.get_channel(id).await.is_none());
    });
}

#[test]
fn reads_counters_through_the_owning_core() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let channel = channelz.channel("dns:///example");
        channel.calls().call_started();
        channel.calls().call_started();
        channel.calls().call_ended(true);
        channel.set_state(ConnectivityState::Ready);
        let sub = channel.subchannel("10.0.0.1:443");
        sub.calls().call_started();
        sub.calls().call_ended(false);
        let socket = sub.socket(
            Some("127.0.0.1:1".parse().unwrap()),
            Some("10.0.0.1:443".parse().unwrap()),
        );
        socket.counters().local_stream_started();
        socket.counters().message_sent();

        let info = channelz.get_channel(channel.id()).await.unwrap();
        assert_eq!(info.target, "dns:///example");
        assert_eq!(info.state, ConnectivityState::Ready);
        assert_eq!((info.calls.started, info.calls.succeeded), (2, 1));
        assert_eq!(info.subchannels.len(), 1);
        assert_eq!(info.subchannels[0].id, sub.id());
        assert!(info.sockets.is_empty());

        let sub_info = channelz.get_subchannel(sub.id()).await.unwrap();
        assert_eq!(sub_info.calls.failed, 1);
        assert_eq!(sub_info.sockets[0].id, socket.id());
        // A subchannel is not a channel, and the other way round.
        assert!(channelz.get_channel(sub.id()).await.is_none());
        assert!(channelz.get_subchannel(channel.id()).await.is_none());

        let socket_info = channelz.get_socket(socket.id()).await.unwrap();
        assert_eq!(socket_info.stats.streams_started, 1);
        assert_eq!(socket_info.stats.messages_sent, 1);
        assert_eq!(socket_info.remote, Some("10.0.0.1:443".parse().unwrap()));

        // Only top-level channels are listed.
        let top = channelz.top_channels(0, 0).await;
        assert_eq!(top.items.len(), 1);
        assert!(top.end);
    });
}

#[test]
fn pages() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let channels: Vec<_> = (0..5).map(|i| channelz.channel(format!("c{i}"))).collect();
        let first = channelz.top_channels(0, 2).await;
        assert_eq!(first.items.len(), 2);
        assert!(!first.end);
        let next = first.items.last().unwrap().id.id + 1;
        let second = channelz.top_channels(next, 2).await;
        assert_eq!(second.items[0].id.id, channels[2].id());
        assert!(!second.end);
        let last = channelz.top_channels(channels[4].id(), 2).await;
        assert_eq!(last.items.len(), 1);
        assert!(last.end);
        let past = channelz.top_channels(channels[4].id() + 1, 2).await;
        assert!(past.items.is_empty() && past.end);
    });
}

#[test]
fn server_sockets_page_and_skip_listeners() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = channelz.server("srv");
        let listen = server.listen_socket(Some("127.0.0.1:50051".parse().unwrap()));
        let sockets: Vec<_> = (0..3).map(|_| server.socket(None, None)).collect();
        server.calls().call_started();

        let info = channelz.get_server(server.id()).await.unwrap();
        assert_eq!(info.calls.started, 1);
        assert_eq!(info.listen_sockets.len(), 1);
        assert_eq!(info.listen_sockets[0].id, listen.id());
        assert_eq!(info.listen_sockets[0].name, "127.0.0.1:50051");

        let page = channelz.server_sockets(server.id(), 0, 2).unwrap();
        let ids: Vec<u64> = page.items.iter().map(|s| s.id).collect();
        assert_eq!(ids, [sockets[0].id(), sockets[1].id()]);
        assert!(!page.end);
        let rest = channelz
            .server_sockets(server.id(), sockets[1].id() + 1, 2)
            .unwrap();
        assert_eq!(rest.items.len(), 1);
        assert!(rest.end);
        assert!(channelz.server_sockets(sockets[0].id(), 0, 0).is_none());

        let servers = channelz.servers(0, 0).await;
        assert_eq!(servers.items.len(), 1);
        drop(sockets);
        let page = channelz.server_sockets(server.id(), 0, 0).unwrap();
        assert!(page.items.is_empty() && page.end);
        assert!(channelz.get_socket(listen.id()).await.is_some());
    });
}

#[test]
fn a_dropped_scope_answers_with_nothing() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = channelz.server("gone");
        let id = server.id();
        drop(server);
        assert!(channelz.get_server(id).await.is_none());
        assert!(channelz.servers(0, 0).await.items.is_empty());
    });
}

#[test]
fn answers_from_another_thread() {
    #[cfg(not(grpc_compio_sim))]
    {
        let channelz = Channelz::new();
        let (ids_tx, ids_rx) = std::sync::mpsc::channel();
        let (stop_tx, stop_rx) = std::sync::mpsc::channel::<()>();
        let owner = {
            let channelz = channelz.clone();
            std::thread::spawn(move || {
                rt::block_on(async move {
                    let server = channelz.server("other core");
                    server.calls().call_started();
                    ids_tx.send(server.id()).unwrap();
                    // Keep the core running (its pump answers) until told.
                    while stop_rx.try_recv().is_err() {
                        rt::sleep(Duration::from_millis(5)).await;
                    }
                });
            })
        };
        let id = ids_rx.recv().unwrap();
        rt::block_on(async {
            let info = channelz.get_server(id).await.unwrap();
            assert_eq!(info.calls.started, 1);
        });
        stop_tx.send(()).unwrap();
        owner.join().unwrap();
        rt::block_on(async {
            assert!(channelz.get_server(id).await.is_none());
        });
    }
}

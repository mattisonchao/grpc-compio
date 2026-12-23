//! The registry, pagination and the slot-local answers, without a server.

use std::time::Duration;

use super::*;
use crate::ConnectivityState;
use crate::rt;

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
        assert!(channelz.channel_info(id).await.is_none());
    });
}

#[test]
fn reads_counters_through_the_owning_slot() {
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

        let info = channelz.channel_info(channel.id()).await.unwrap();
        assert_eq!(info.target, "dns:///example");
        assert_eq!(info.state, ConnectivityState::Ready);
        assert_eq!((info.calls.started, info.calls.succeeded), (2, 1));
        assert_eq!(info.subchannels.len(), 1);
        assert_eq!(info.subchannels[0].id, sub.id());
        assert!(info.sockets.is_empty());

        let sub_info = channelz.subchannel_info(sub.id()).await.unwrap();
        assert_eq!(sub_info.calls.failed, 1);
        assert_eq!(sub_info.sockets[0].id, socket.id());
        // A subchannel is not a channel, and the other way round.
        assert!(channelz.channel_info(sub.id()).await.is_none());
        assert!(channelz.subchannel_info(channel.id()).await.is_none());

        let socket_info = channelz.socket_info(socket.id()).await.unwrap();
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

        let info = channelz.server_info(server.id()).await.unwrap();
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
        assert!(channelz.socket_info(listen.id()).await.is_some());
    });
}

#[test]
fn a_dropped_scope_answers_with_nothing() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = channelz.server("gone");
        let id = server.id();
        drop(server);
        assert!(channelz.server_info(id).await.is_none());
        assert!(channelz.servers(0, 0).await.items.is_empty());
    });
}

#[test]
fn answers_from_another_thread() {
    {
        let channelz = Channelz::new();
        let (ids_tx, ids_rx) = std::sync::mpsc::channel();
        let (stop_tx, stop_rx) = std::sync::mpsc::channel::<()>();
        let owner = {
            let channelz = channelz.clone();
            std::thread::spawn(move || {
                rt::block_on(async move {
                    let server = channelz.server("other slot");
                    server.calls().call_started();
                    ids_tx.send(server.id()).unwrap();
                    // Keep the slot running (its pump answers) until told.
                    while stop_rx.try_recv().is_err() {
                        rt::sleep(Duration::from_millis(5)).await;
                    }
                });
            })
        };
        let id = ids_rx.recv().unwrap();
        rt::block_on(async {
            let info = channelz.server_info(id).await.unwrap();
            assert_eq!(info.calls.started, 1);
        });
        stop_tx.send(()).unwrap();
        owner.join().unwrap();
        rt::block_on(async {
            assert!(channelz.server_info(id).await.is_none());
        });
    }
}

#[test]
fn traces_creation_state_changes_and_children() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let channel = channelz.channel("dns:///t");
        channel.set_state(ConnectivityState::Connecting);
        channel.set_state(ConnectivityState::Connecting);
        channel.set_state(ConnectivityState::TransientFailure);
        let sub = channel.subchannel("10.0.0.1:1");
        let sub_id = sub.id();
        drop(sub);
        channel.trace(Severity::Error, "resolver failed");

        let info = channelz.channel_info(channel.id()).await.unwrap();
        let events: Vec<_> = info
            .trace
            .events
            .iter()
            .map(|e| (e.description.as_str(), e.severity))
            .collect();
        assert_eq!(
            events,
            [
                ("Channel created", Severity::Info),
                ("Connectivity state changed to CONNECTING", Severity::Info),
                (
                    "Connectivity state changed to TRANSIENT_FAILURE",
                    Severity::Warning
                ),
                ("Child subchannel created", Severity::Info),
                ("Child subchannel deleted", Severity::Info),
                ("resolver failed", Severity::Error),
            ]
        );
        assert_eq!(info.trace.events_logged, 6);
        match &info.trace.events[3].child {
            Some(TraceChild::Subchannel(child)) => assert_eq!(child.id, sub_id),
            other => panic!("{other:?}"),
        }

        let server = channelz.server("s");
        server.trace(Severity::Info, "serving");
        let info = channelz.server_info(server.id()).await.unwrap();
        assert_eq!(info.trace.events.len(), 2);
        assert_eq!(info.trace.events[0].description, "Server created");
    });
}

#[test]
fn sockets_report_security_and_peer_limits() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = channelz.server("s");
        let socket = server.socket(None, None);
        socket.set_security(Security::tls(
            "TLS13_AES_128_GCM_SHA256",
            None,
            Some(vec![1, 2, 3]),
        ));
        socket.counters().set_peer_max_concurrent_streams(Some(100));
        socket.counters().goaway_received(0);
        let info = channelz.socket_info(socket.id()).await.unwrap();
        let security = info.security.unwrap();
        assert_eq!(security.cipher_suite, "TLS13_AES_128_GCM_SHA256");
        assert_eq!(security.remote_certificate, Some(vec![1, 2, 3]));
        assert_eq!(info.stats.peer_max_concurrent_streams, Some(100));
        assert_eq!(info.stats.received_goaway, Some(0));
    });
}

#[test]
fn trace_memory_applies_to_nodes_registered_after_it() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let before = channelz.channel("dns:///before");
        // Set through a clone: the registry is shared.
        let _ = channelz.clone().max_trace_event_memory_per_node(0);
        let channel = channelz.channel("dns:///t");
        channel.trace(Severity::Error, "resolver failed");
        let sub = channel.subchannel("10.0.0.1:1");
        sub.trace(Severity::Info, "connecting");
        let server = channelz.server("s");
        server.trace(Severity::Info, "serving");
        for info in [
            channelz.channel_info(channel.id()).await.unwrap(),
            channelz.subchannel_info(sub.id()).await.unwrap(),
        ] {
            assert_eq!(info.trace.events_logged, 0);
            assert!(info.trace.events.is_empty());
        }
        let info = channelz.server_info(server.id()).await.unwrap();
        assert!(info.trace.events.is_empty());
        // The channel registered before keeps its trace.
        before.trace(Severity::Info, "still here");
        let info = channelz.channel_info(before.id()).await.unwrap();
        assert_eq!(info.trace.events.len(), 2);
    });
}

/// Nested channels trace their creation and deletion as channel children,
/// a channel can take its state from a function, and the nodes and the
/// registry describe themselves.
#[test]
fn nested_channels_live_states_and_debug() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let channel = channelz.channel("dns:///outer");
        channel.state_from(|| ConnectivityState::Ready);
        let nested = channel.channel("dns:///inner");
        let nested_id = nested.id();
        assert_eq!(
            format!("{nested:?}"),
            format!("ChannelNode {{ id: {nested_id}, .. }}")
        );
        drop(nested);

        let info = channelz.channel_info(channel.id()).await.unwrap();
        assert_eq!(info.state, ConnectivityState::Ready);
        let children: Vec<_> = info
            .trace
            .events
            .iter()
            .filter_map(|e| match &e.child {
                Some(TraceChild::Channel(child)) => Some((e.description.as_str(), child.id)),
                _ => None,
            })
            .collect();
        assert_eq!(
            children,
            [
                ("Child channel created", nested_id),
                ("Child channel deleted", nested_id),
            ]
        );

        let server = channelz.server("s");
        let socket = server.socket(None, None);
        assert_eq!(
            format!("{server:?}"),
            format!("ServerNode {{ id: {}, .. }}", server.id())
        );
        assert!(format!("{socket:?}").contains(&socket.id().to_string()));
        assert_eq!(format!("{channelz:?}"), "Channelz { entities: 3 }");
    });
}

/// Asking for an entity as the wrong kind finds nothing: a socket is no
/// server, and a channel no socket.
#[test]
fn the_wrong_kind_is_not_found() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = channelz.server("s");
        let socket = server.socket(None, None);
        let channel = channelz.channel("c");
        assert!(channelz.server_info(socket.id()).await.is_none());
        assert!(channelz.socket_info(channel.id()).await.is_none());
    });
}

/// A scope whose runtime ended answers the ask it was left with, and every
/// later ask, with nothing.
#[cfg(not(compio_sim))]
#[test]
fn a_scope_whose_runtime_ended_answers_with_nothing() {
    use std::future::Future;
    use std::task::{Context, Waker};

    let channelz = Channelz::new();
    let channel = rt::block_on(async {
        let channel = channelz.channel("orphan");
        // The scope's pump waits for asks.
        rt::yield_now().await;
        // Asked, but the runtime ends before the pump answers.
        let mut info = std::pin::pin!(channelz.channel_info(channel.id()));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(info.as_mut().poll(&mut cx).is_pending());
        channel
    });
    let info = rt::block_on(channelz.channel_info(channel.id()));
    assert!(info.is_none());
}

/// A slot too busy to answer is given up on after the answer timeout: the
/// entity reads as gone. Takes the timeout (5 s) of real time.
#[cfg(not(compio_sim))]
#[test]
fn a_slot_that_never_answers_is_given_up_on() {
    let channelz = Channelz::new();
    let (ids_tx, ids_rx) = std::sync::mpsc::channel();
    let (stop_tx, stop_rx) = std::sync::mpsc::channel::<()>();
    let owner = {
        let channelz = channelz.clone();
        std::thread::spawn(move || {
            rt::block_on(async move {
                let server = channelz.server("stuck slot");
                ids_tx.send(server.id()).unwrap();
                // Blocks the slot: its pump never runs.
                stop_rx.recv().unwrap();
            });
        })
    };
    let id = ids_rx.recv().unwrap();
    rt::block_on(async {
        assert!(channelz.server_info(id).await.is_none());
    });
    stop_tx.send(()).unwrap();
    owner.join().unwrap();
}

// A scope's pump runs on its owning slot, and readers ask from any thread:
// each wakes the other from its own thread. Through the wake gate, the
// woken task is woken from its own thread, never through compio's bounded
// queue from the other.

#[test]
fn a_reader_on_another_thread_wakes_the_pump_through_the_gate() {
    rt::test(|| async {
        let mailbox = std::sync::Arc::new(node::Mailbox::default());
        let (woken_on, waker) = crate::test_support::WokenOn::waker();
        assert!(
            mailbox
                .poll_asks(&mut std::task::Context::from_waker(&waker))
                .is_pending()
        );
        let reader = mailbox.clone();
        std::thread::spawn(move || reader.ask(vec![1]))
            .join()
            .expect("the reader ran");
        assert_eq!(
            woken_on.thread().await,
            Some(std::thread::current().id()),
            "woken from the reader's thread, through compio's queue",
        );
    });
}

#[test]
fn the_pump_on_another_thread_wakes_the_reader_through_the_gate() {
    rt::test(|| async {
        let mailbox = node::Mailbox::default();
        let reply = mailbox.ask(vec![1]);
        let mut waiting = std::pin::pin!(reply.wait());
        let (woken_on, waker) = crate::test_support::WokenOn::waker();
        assert!(
            waiting
                .as_mut()
                .poll(&mut std::task::Context::from_waker(&waker))
                .is_pending()
        );
        let pump = reply.clone();
        std::thread::spawn(move || pump.fill(std::collections::HashMap::new()))
            .join()
            .expect("the pump ran");
        assert_eq!(
            woken_on.thread().await,
            Some(std::thread::current().id()),
            "woken from the pump's thread, through compio's queue",
        );
    });
}

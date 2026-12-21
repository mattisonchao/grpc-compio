use super::*;

#[test]
fn call_counters_count() {
    rt::test(|| async {
        let calls = CallCounters::default();
        assert_eq!(calls.stats(), CallStats::default());
        calls.call_started();
        calls.call_started();
        calls.call_ended(true);
        calls.call_ended(false);
        let stats = calls.stats();
        assert_eq!((stats.started, stats.succeeded, stats.failed), (2, 1, 1));
        assert!(stats.last_started.is_some());
    });
}

#[test]
fn socket_counters_count() {
    rt::test(|| async {
        let socket = SocketCounters::default();
        socket.remote_stream_started();
        socket.local_stream_started();
        socket.message_received();
        socket.message_sent();
        socket.message_sent();
        socket.stream_ended(true);
        socket.stream_ended(false);
        socket.keepalive_sent();
        let stats = socket.stats();
        assert_eq!(stats.streams_started, 2);
        assert_eq!((stats.streams_succeeded, stats.streams_failed), (1, 1));
        assert_eq!((stats.messages_sent, stats.messages_received), (2, 1));
        assert_eq!(stats.keepalives_sent, 1);
        assert!(stats.last_local_stream_created.is_some());
        assert!(stats.last_remote_stream_created.is_some());
        assert!(stats.last_message_sent.is_some());
        assert!(stats.last_message_received.is_some());
    });
}

#[test]
fn wall_times_follow_the_runtime_clock() {
    rt::test(|| async {
        let calls = CallCounters::default();
        calls.call_started();
        rt::sleep(std::time::Duration::from_millis(100)).await;
        let before = SystemTime::now();
        let started = calls.stats().last_started.unwrap();
        let ago = before.duration_since(started).unwrap_or_default();
        assert!(ago >= std::time::Duration::from_millis(90), "{ago:?}");
    });
}

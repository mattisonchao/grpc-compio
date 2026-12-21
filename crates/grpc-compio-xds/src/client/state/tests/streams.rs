use super::*;

#[test]
fn reconnect_after_response_resubscribes_at_once() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    s.watch(LDS, "l1", 1, t0);
    s.watch(LDS, "l2", 2, t0);
    s.watch(ResourceType::Cluster, "c1", 3, t0);
    out(&mut s);
    s.on_response(1, response(LDS, "v1", "n1", vec![listener("l1", "r")]), t0);
    out(&mut s);

    let t1 = t0 + Duration::from_secs(5);
    s.on_stream_closed(1, "reset", t1, 0);
    let o = out(&mut s);
    // Not an error after a response (gRFC A57): nobody hears of it, and
    // l1 keeps its cache.
    assert!(o.events.is_empty(), "{:?}", o.events);
    assert_eq!(o.starts, vec![2]);
    // Both types are resubscribed with the last accepted version and no
    // nonce; the node goes with the first request.
    assert_eq!(o.sent.len(), 2);
    let lds = o
        .sent
        .iter()
        .find(|r| r.type_url == LDS.type_url())
        .unwrap();
    assert_eq!(lds.resource_names, vec!["l1", "l2"]);
    assert_eq!(lds.version_info, "v1");
    assert_eq!(lds.response_nonce, "");
    assert!(o.sent[0].node.is_some());
    assert!(o.sent[1].node.is_none());
    // Once the new stream reaches the server, only names without data
    // have timers again, counted afresh.
    assert_eq!(s.poll_timeout(), None);
    s.on_stream_connected(2, t1);
    assert_eq!(s.poll_timeout(), Some(t1 + DNE));
    s.on_timer(t1 + DNE);
    let o = out(&mut s);
    let mut dne: Vec<_> = o
        .events
        .iter()
        .filter(|(_, e)| not_found(e))
        .map(|(w, _)| *w)
        .collect();
    dne.sort();
    assert_eq!(dne, [2, 3]);

    // Events for the old stream are ignored.
    s.on_response(1, response(LDS, "v9", "n9", vec![listener("l2", "r")]), t0);
    assert!(out(&mut s).sent.is_empty());
    s.on_stream_closed(1, "late", t0, 0);
    assert!(out(&mut s).starts.is_empty());

    // The cached l1 is still served to new watchers.
    s.watch(LDS, "l1", 4, t0);
    let o = out(&mut s);
    assert!(listener_of(&o.events[0].1).name == "l1");
}

/// gRFC A57: the does-not-exist timer starts once the subscription is on
/// a stream that reached the server, not while the channel connects;
/// a stream that fails before answering starts it afresh on the next.
#[test]
fn does_not_exist_timers_wait_for_the_stream_to_reach_the_server() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    s.watch(LDS, "l1", 1, t0);
    assert_eq!(out(&mut s).sent.len(), 1);
    // Still connecting, for much longer than the timeout.
    let t1 = t0 + 10 * DNE;
    assert_eq!(s.poll_timeout(), None);
    s.on_timer(t1);
    assert!(out(&mut s).events.is_empty());

    // Connected: the timer counts from now.
    s.on_stream_connected(1, t1);
    assert_eq!(s.poll_timeout(), Some(t1 + DNE));
    // A name subscribed on the connected stream starts at once.
    let t2 = t1 + Duration::from_secs(1);
    s.watch(LDS, "l2", 2, t2);
    out(&mut s);
    // A second "connected" for the same stream changes nothing.
    s.on_stream_connected(1, t2);
    assert_eq!(s.poll_timeout(), Some(t1 + DNE));

    // The stream fails before any answer: no timer while it is down,
    // nor while the next one connects.
    let t3 = t1 + Duration::from_secs(10);
    s.on_stream_closed(1, "refused", t3, MID);
    out(&mut s);
    assert_eq!(s.poll_timeout(), Some(t3 + Duration::from_secs(1)));
    let t4 = t3 + Duration::from_secs(1);
    s.on_timer(t4);
    assert_eq!(out(&mut s).starts, [2]);
    assert_eq!(s.poll_timeout(), None);
    s.on_timer(t4 + 2 * DNE);
    assert!(out(&mut s).events.is_empty());
    // Connected again: both timers start afresh.
    let t5 = t4 + 2 * DNE;
    s.on_stream_connected(2, t5);
    assert_eq!(s.poll_timeout(), Some(t5 + DNE));
    s.on_timer(t5 + DNE);
    let o = out(&mut s);
    assert_eq!(o.events.len(), 2);
    assert!(o.events.iter().all(|(_, e)| not_found(e)));

    // A late "connected" of an old stream is ignored.
    s.on_stream_connected(1, t5);
    assert!(out(&mut s).events.is_empty());
}

/// gRFC A57: a stream that ends before any response is a connectivity
/// error every watcher hears, with the reason; watchers with data keep
/// it. One that ends after a response is not an error.
#[test]
fn only_a_stream_failing_before_any_response_is_an_error() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    s.watch(LDS, "l1", 1, t0);
    s.watch(ResourceType::Cluster, "c1", 2, t0);
    out(&mut s);
    s.on_response(1, response(LDS, "v1", "n1", vec![listener("l1", "r")]), t0);
    out(&mut s);

    // After a response: quiet, and straight back.
    s.on_stream_closed(1, "max connection age", t0, MID);
    let o = out(&mut s);
    assert!(o.events.is_empty());
    assert_eq!(o.starts, [2]);

    // Before any response: every watcher hears why, the one with data
    // too, and the data stays.
    s.on_stream_closed(2, "connection refused", t0, MID);
    let o = out(&mut s);
    let mut told: Vec<_> = o
        .events
        .iter()
        .map(|(w, e)| match e {
            Event::Error(m) | Event::Ambient(m) => {
                assert!(m.message().contains("connection refused"), "{m}");
                assert_eq!(m.code(), Code::Unavailable);
                // The watcher with data keeps it.
                assert_eq!(matches!(e, Event::Ambient(_)), *w == 1);
                *w
            }
            other => panic!("{other:?}"),
        })
        .collect();
    told.sort();
    assert_eq!(told, [1, 2]);
    let d: BTreeMap<_, _> = s.dump().into_iter().map(|d| (d.name.clone(), d)).collect();
    assert_eq!(d["l1"].status, ResourceStatus::Acked);

    // A watcher of a name without data, arriving while the server is
    // unreachable, hears why at once; one of a cached name gets the
    // data.
    s.watch(LDS, "l3", 3, t0);
    let o = out(&mut s);
    assert!(matches!(&o.events[..], [(3, Event::Error(m))] if m.message().contains("refused")));
    s.watch(LDS, "l1", 4, t0);
    let o = out(&mut s);
    assert!(matches!(
        &o.events[..],
        [(4, Event::Resource(_)), (4, Event::Ambient(_))]
    ));

    // Reconnected, and still unanswered: the error stands.
    s.on_timer(t0 + Duration::from_secs(1));
    out(&mut s);
    s.on_stream_connected(3, t0 + Duration::from_secs(1));
    s.watch(LDS, "l5", 5, t0 + Duration::from_secs(1));
    assert!(matches!(&out(&mut s).events[..], [(5, Event::Error(_))]));
    // A response clears it.
    s.on_response(3, response(LDS, "v1", "n2", vec![listener("l1", "r")]), t0);
    out(&mut s);
    s.watch(LDS, "l6", 6, t0);
    assert!(out(&mut s).events.is_empty());
}

#[test]
fn reconnect_without_response_backs_off() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    s.watch(LDS, "l1", 1, t0);
    out(&mut s);
    // Middle of the jitter range: exactly the base delay.
    let mid = 1u64 << 63;
    s.on_stream_closed(1, "refused", t0, mid);
    let o = out(&mut s);
    assert!(o.starts.is_empty());
    assert_eq!(s.poll_timeout(), Some(t0 + Duration::from_secs(1)));
    // No timers run while disconnected.
    s.on_timer(t0 + Duration::from_millis(999));
    assert!(out(&mut s).events.is_empty());

    // A watch during backoff waits for the stream.
    s.watch(LDS, "l2", 2, t0);
    assert!(out(&mut s).sent.is_empty());

    let t1 = t0 + Duration::from_secs(1);
    s.on_timer(t1);
    let o = out(&mut s);
    assert_eq!(o.starts, vec![2]);
    assert_eq!(o.sent[0].resource_names, vec!["l1", "l2"]);

    // The next failure waits 1.6x longer; then 2.56x.
    s.on_stream_closed(2, "refused", t1, mid);
    assert_eq!(s.poll_timeout(), Some(t1 + Duration::from_millis(1600)));
    let t2 = t1 + Duration::from_millis(1600);
    s.on_timer(t2);
    s.on_stream_closed(3, "refused", t2, mid);
    assert_eq!(s.poll_timeout(), Some(t2 + Duration::from_millis(2560)));
    // Jitter stays within 20%.
    let t3 = t2 + Duration::from_millis(2560);
    s.on_timer(t3);
    s.on_stream_closed(4, "refused", t3, 0);
    let low = s.poll_timeout().unwrap() - t3;
    assert!(low >= Duration::from_millis(4096).mul_f64(0.8) - Duration::from_millis(1));
    assert!(low < Duration::from_millis(4096));

    // A response resets the backoff.
    let t4 = t3 + Duration::from_secs(10);
    s.on_timer(t4);
    out(&mut s);
    s.on_response(5, response(LDS, "v1", "n1", vec![]), t4);
    s.on_stream_closed(5, "x", t4, mid);
    // Got a response: reconnect at once.
    assert_eq!(out(&mut s).starts, vec![6]);
    s.on_stream_closed(6, "x", t4, mid);
    assert_eq!(s.poll_timeout(), Some(t4 + Duration::from_secs(1)));
}

#[test]
fn dump_reports_each_resource() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    for (i, n) in ["acked", "nacked", "missing", "waiting"].iter().enumerate() {
        s.watch(LDS, n, i as u64, t0);
    }
    s.on_response(
        1,
        response(
            LDS,
            "v1",
            "n1",
            vec![listener("acked", "r"), listener("nacked", "r")],
        ),
        t0,
    );
    s.on_response(
        1,
        response(
            LDS,
            "v2",
            "n2",
            vec![listener("acked", "r"), bad_listener("nacked")],
        ),
        t0,
    );
    s.on_timer(t0 + DNE);
    s.watch(LDS, "waiting", 9, t0 + DNE);
    s.unwatch(3, t0 + DNE);
    let d: BTreeMap<_, _> = s.dump().into_iter().map(|d| (d.name.clone(), d)).collect();
    assert_eq!(d["acked"].status, ResourceStatus::Acked);
    assert_eq!(d["acked"].version, "v2");
    assert!(d["acked"].raw.is_some());
    assert_eq!(d["nacked"].status, ResourceStatus::Nacked);
    let (details, version) = d["nacked"].nack.clone().unwrap();
    assert!(details.contains("no api_listener"));
    assert_eq!(version, "v2");
    // The last good version is still cached.
    assert_eq!(d["nacked"].version, "v1");
    assert_eq!(d["missing"].status, ResourceStatus::DoesNotExist);
    assert_eq!(d["waiting"].status, ResourceStatus::DoesNotExist);
    assert_eq!(d.len(), 4);
}

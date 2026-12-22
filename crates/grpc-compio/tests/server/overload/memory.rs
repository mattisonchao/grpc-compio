//! The memory budget, and calls cancelled while they wait.

use super::*;

/// Opened by the test: until then, `Slow` calls take nothing.
type Gate = std::rc::Rc<std::cell::Cell<bool>>;

/// Echoes the request; `Slow` first waits for `gate` to open (for at most
/// 10 s), leaving what arrived buffered however slow the machine.
fn slow_echo(gate: Gate) -> common::script::Script {
    script(move |mut call: Call| {
        let gate = gate.clone();
        async move {
            if call.path().ends_with("/Slow") {
                let give_up = rt::now() + Duration::from_secs(10);
                while !gate.get() && rt::now() < give_up {
                    rt::sleep(MS).await;
                }
            }
            match call.requests.message().await {
                Ok(Some(message)) => {
                    let _ = call.responses.send_message(message).await;
                    Status::ok("")
                }
                Ok(None) => Status::ok(""),
                Err(status) => status,
            }
        }
    })
}

/// A server on `max` bytes of memory budget whose observer keeps what
/// overload protection did, and the gate of its `Slow` calls.
async fn on_budget(max: usize) -> (common::Running, Events, Gate) {
    let events = Events::default();
    let gate = Gate::default();
    let shed = LoadShed::new()
        .max_buffered_bytes(max)
        .retry_pushback(Duration::from_millis(100));
    let server = Server::builder().observer(events.clone()).load_shed(shed);
    let server = common::start(slow_echo(gate.clone()), server).await;
    (server, events, gate)
}

/// Calls `Echo` on `h2` until the answer is `code`, for at most 10 s: the
/// server's state, not a timed window, decides when.
async fn echo_until(h2: &mut h2::client::SendRequest<Bytes>, code: Code) -> common::Answer {
    let give_up = rt::now() + Duration::from_secs(10);
    loop {
        let answer = call(h2, request(&path("Echo"), &[]), framed(b"b")).await;
        if answer.code() == code {
            return answer;
        }
        assert!(rt::now() < give_up, "no {code:?} within 10 s");
        rt::sleep(MS).await;
    }
}

/// Each overload event is a memory-budget one.
fn all_over_budget(events: &Events) -> usize {
    let seen = events.0.lock().unwrap();
    for event in seen.iter() {
        let OverloadEvent::CallOverMemoryBudget { peer } = event else {
            panic!("expected only memory-budget events, got {event:?}");
        };
        assert!(peer.is_some());
    }
    seen.len()
}

#[test]
fn a_slot_holding_its_memory_budget_sheds_new_calls_until_handlers_take_it() {
    rt::test(|| async {
        let (server, events, gate) = on_budget(100).await;
        let one = connect(server.addr).await;
        let mut two = connect(server.addr).await;
        // 5 + 95 bytes, the whole budget, held while its handler waits.
        let (a, mut tx) = open(&one, request(&path("Slow"), &[])).await;
        tx.send_data(framed(&[7; 95]), true).unwrap();

        // Shed once A's bytes have arrived (earlier calls fit and pass).
        let b = echo_until(&mut two, Code::ResourceExhausted).await;
        assert!(
            b.status().message().contains("memory budget"),
            "{}",
            b.status().message()
        );
        assert!(b.trailers.is_none(), "shed at once, Trailers-Only");
        assert_eq!(b.grpc()["grpc-retry-pushback-ms"], "100");

        // A's handler takes its message: the slot has room again.
        gate.set(true);
        let a = read_answer(a).await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(a.messages(), [Bytes::from(vec![7; 95])]);
        let c = call(&mut two, request(&path("Echo"), &[]), framed(b"c")).await;
        assert_eq!(c.code(), Code::Ok);
        assert_eq!(all_over_budget(&events), 1);
        server.shutdown().await;
    });
}

#[test]
fn a_message_that_does_not_fit_fails_its_call_and_frees_its_bytes() {
    rt::test(|| async {
        let (server, events, _gate) = on_budget(1000).await;
        let h2 = connect(server.addr).await;
        // Announces 2000 bytes, of which 100 arrive: the call fails before
        // the rest does.
        let (big, mut tx) = open(&h2, request(&path("Echo"), &[])).await;
        tx.send_data(framed(&[1; 2000]).slice(..105), false)
            .unwrap();
        let big = read_answer(big).await;
        assert_eq!(big.code(), Code::ResourceExhausted);
        assert!(
            big.status().message().contains("memory budget"),
            "{}",
            big.status().message()
        );
        assert_eq!(big.grpc()["grpc-retry-pushback-ms"], "100");
        drop(tx);

        // None of its bytes still count: a message needing 995 of the 1000
        // bytes fits, arriving in two parts.
        let (fits, mut tx) = open(&h2, request(&path("Echo"), &[])).await;
        let message = framed(&[2; 990]);
        tx.send_data(message.slice(..505), false).unwrap();
        rt::sleep(10 * MS).await;
        tx.send_data(message.slice(505..), true).unwrap();
        let fits = read_answer(fits).await;
        assert_eq!(fits.code(), Code::Ok);
        assert_eq!(fits.messages(), [Bytes::from(vec![2; 990])]);
        assert_eq!(all_over_budget(&events), 1);
        server.shutdown().await;
    });
}

#[test]
fn a_reset_call_frees_its_bytes() {
    rt::test(|| async {
        let (server, events, gate) = on_budget(100).await;
        let one = connect(server.addr).await;
        let mut two = connect(server.addr).await;
        let (_a, mut tx) = open(&one, request(&path("Slow"), &[])).await;
        tx.send_data(framed(&[7; 95]), false).unwrap();
        echo_until(&mut two, Code::ResourceExhausted).await;

        // The client gives up on A while its handler still waits: the gate
        // stays shut, so only the reset can give the bytes back. Calls made
        // before the server has seen it are shed, as B was.
        tx.send_reset(h2::Reason::CANCEL);
        echo_until(&mut two, Code::Ok).await;
        assert!(all_over_budget(&events) >= 1);
        gate.set(true);
        server.shutdown().await;
    });
}

// Bug hunt (server): a call cancelled while it waits must leave the queue
// at once, giving back its connection's and its slot's queue place.

#[test]
fn a_call_cancelled_while_waiting_frees_its_connection_queue_slot() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let events = Events::default();
        let server = Server::builder()
            .observer(events.clone())
            .concurrency_limit_per_connection(1)
            .queue_limit_per_connection(1);
        let server = common::start(service, server).await;
        let h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let mut b = held(&h2).await;
        rt::sleep(10 * MS).await;
        // The client gives up on B while it waits.
        b.tx.send_reset(h2::Reason::CANCEL);
        rt::sleep(10 * MS).await;
        // B's place is free: C waits instead of being shed.
        let c = held(&h2).await;
        rt::sleep(10 * MS).await;
        let shed = events
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|e| matches!(e, OverloadEvent::CallShed { .. }))
            .count();
        assert_eq!(
            shed, 0,
            "C was shed: cancelled B still holds the only queue place"
        );
        let cancelled = events
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|e| matches!(e, OverloadEvent::QueuedCallCancelled { .. }))
            .count();
        assert_eq!(cancelled, 1, "B's cancel is reported once");
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(c.release(b"c").await.code(), Code::Ok);
        server.shutdown().await;
        drop(started);
    });
}

#[test]
fn a_call_cancelled_while_waiting_frees_its_slot_queue_slot() {
    rt::test(|| async {
        let (service, _started) = counted_echo();
        let server = Server::builder()
            .concurrency_limit_per_connection(1)
            .load_shed(LoadShed::new().queue_limit(1));
        let server = common::start(service, server).await;
        let one = connect(server.addr).await;
        let two = connect(server.addr).await;
        let a = held(&one).await;
        let mut b = held(&one).await;
        rt::sleep(10 * MS).await;
        b.tx.send_reset(h2::Reason::CANCEL);
        rt::sleep(10 * MS).await;
        // Connection two: C runs, D waits in the slot's queue place B gave back.
        let c = held(&two).await;
        let mut d = held(&two).await;
        let early = rt::timeout(20 * MS, &mut d.response).await;
        assert!(
            early.is_err(),
            "D was answered at once ({:?}): the slot still counts cancelled B as waiting",
            early
                .ok()
                .map(|r| r.map(|r| r.headers().get("grpc-message").cloned()))
        );
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(c.release(b"c").await.code(), Code::Ok);
        assert_eq!(
            d.release(b"d").await.code(),
            Code::Ok,
            "D runs once C ended"
        );
        server.shutdown().await;
    });
}

#[test]
fn a_call_cancelled_while_waiting_never_runs_its_handler() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let server = Server::builder().concurrency_limit_per_connection(1);
        let server = common::start(service, server).await;
        let h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let mut b = held(&h2).await;
        rt::sleep(10 * MS).await;
        b.tx.send_reset(h2::Reason::CANCEL);
        rt::sleep(10 * MS).await;
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        rt::sleep(10 * MS).await;
        assert_eq!(started.get(), 1, "cancelled B's handler ran once A ended");
        server.shutdown().await;
    });
}

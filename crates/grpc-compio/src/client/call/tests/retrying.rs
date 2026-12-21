use super::*;

// Attempts: retries and hedging, each attempt answering when the test says.

const PATH: &str = "/test.Svc/Call";

fn policy(json: &str) -> Policy {
    let config =
        format!(r#"{{"methodConfig": [{{"name": [{{"service": "test.Svc"}}], {json}}}]}}"#)
            .parse::<ServiceConfig>()
            .unwrap();
    let method = config.method_config(PATH).unwrap();
    match (method.retry_policy(), method.hedging_policy()) {
        (Some(retry), _) => Policy::Retry(retry.clone()),
        (_, Some(hedging)) => Policy::Hedging(hedging.clone()),
        _ => unreachable!("a policy"),
    }
}

/// Retries UNAVAILABLE after at most 10 ms.
fn retry(max_attempts: u32) -> Policy {
    policy(&format!(
        r#""retryPolicy": {{"maxAttempts": {max_attempts}, "initialBackoff": "0.01s",
            "maxBackoff": "0.01s", "backoffMultiplier": 1,
            "retryableStatusCodes": ["UNAVAILABLE"]}}"#
    ))
}

/// A hedged attempt every 10 ms.
fn hedging(max_attempts: u32) -> Policy {
    policy(&format!(
        r#""hedgingPolicy": {{"maxAttempts": {max_attempts}, "hedgingDelay": "0.01s",
            "nonFatalStatusCodes": ["UNAVAILABLE"]}}"#
    ))
}

/// An opening the test answers.
#[derive(Default)]
struct Slot {
    result: RefCell<Option<Result<Box<dyn CallStream>, Status>>>,
    waker: RefCell<Option<Waker>>,
}

#[derive(Default)]
struct Opens {
    heads: Vec<HeaderMap>,
    /// What the next openings give at once, in order.
    ready: VecDeque<Result<Box<dyn CallStream>, Status>>,
    /// Openings waiting for the test, oldest first.
    waiting: VecDeque<Rc<Slot>>,
}

/// Opens the call's other attempts as the test says.
#[derive(Clone, Default)]
struct Reopener(Rc<RefCell<Opens>>);

impl Reopen for Reopener {
    fn reopen(&self, head: Request<()>) -> OpenFuture {
        let slot = Rc::new(Slot::default());
        let mut opens = self.0.borrow_mut();
        opens.heads.push(head.headers().clone());
        match opens.ready.pop_front() {
            Some(result) => *slot.result.borrow_mut() = Some(result),
            None => opens.waiting.push_back(slot.clone()),
        }
        Box::pin(poll_fn(move |cx| match slot.result.borrow_mut().take() {
            Some(result) => Poll::Ready(result),
            None => {
                *slot.waker.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            }
        }))
    }
}

impl Reopener {
    /// The next opening gives `result` at once.
    fn then(&self, result: Result<Box<dyn CallStream>, Status>) {
        self.0.borrow_mut().ready.push_back(result);
    }

    /// The oldest opening still waiting gives `result`.
    fn open_waiting(&self, result: Result<Box<dyn CallStream>, Status>) {
        let slot = self.0.borrow_mut().waiting.pop_front().expect("waiting");
        *slot.result.borrow_mut() = Some(result);
        if let Some(waker) = slot.waker.borrow_mut().take() {
            waker.wake();
        }
    }

    fn opened(&self) -> usize {
        self.0.borrow().heads.len()
    }

    /// The `grpc-previous-rpc-attempts` of each opening.
    fn previous(&self) -> Vec<String> {
        self.0
            .borrow()
            .heads
            .iter()
            .map(|h| {
                h.get("grpc-previous-rpc-attempts")
                    .map_or("-".to_owned(), |v| v.to_str().unwrap().to_owned())
            })
            .collect()
    }
}

/// A call on `first` that makes more attempts under `policy`, through
/// `opens`, buffering up to `buffer` bytes of request.
fn retrying_call(
    first: &Fake,
    policy: Policy,
    opens: &Reopener,
    buffer: usize,
) -> Rc<ClientStream> {
    let mut options = options();
    options.retry = Some(RetryOptions {
        reopen: Rc::new(opens.clone()),
        uri: Uri::from_static("http://test.example/test.Svc/Call"),
        headers: HeaderMap::new(),
        policy,
        buffer: ReplayBuffer::new(buffer, BufferPool::new(usize::MAX)),
        throttle: Rc::new(Cell::new(None)),
    });
    Rc::new(ClientStream::new(first.stream(), options))
}

/// Reads the response headers of `call` on a task of their own.
fn headers_of(call: &Rc<ClientStream>) -> rt::JoinHandle<Result<MetadataMap, Status>> {
    let call = call.clone();
    rt::spawn(async move { call.headers().await })
}

/// Waits until `done`, for at most 10 s.
async fn wait_until(what: &str, done: impl Fn() -> bool) {
    for _ in 0..10_000 {
        if done() {
            return;
        }
        rt::sleep(Duration::from_millis(1)).await;
    }
    panic!("timed out waiting until {what}");
}

fn bytes(s: &'static str) -> Bytes {
    Bytes::from_static(s.as_bytes())
}

/// A hedged attempt that opens mid-request gets the messages after it
/// and the end straight away, and is reset when the first attempt wins.
#[test]
fn an_open_hedge_takes_the_rest_of_the_request_then_loses() {
    rt::test(|| async {
        let (a, b) = (Fake::default(), Fake::default());
        let opens = Reopener::default();
        opens.then(Ok(b.stream()));
        let call = retrying_call(&a, hedging(2), &opens, 1 << 16);
        let seen = Seen::default();
        call.add_tap(Box::new(Recorder(seen.clone())));
        call.send_message(bytes("one")).await.unwrap();
        let headers = headers_of(&call);
        wait_until("the hedge has the request so far", || {
            b.messages() == [bytes("one")]
        })
        .await;
        call.send_message(bytes("two")).await.unwrap();
        call.close_send();
        for attempt in [&a, &b] {
            assert_eq!(attempt.messages(), [bytes("one"), bytes("two")]);
            assert!(attempt.ended());
        }
        a.answer();
        headers.await.unwrap().unwrap();
        assert_eq!(b.resets(), [Reset::Cancel]);
        assert!(a.resets().is_empty());
        assert_eq!(opens.previous(), ["1"]);
        assert!(seen.has("attempt Cancelled transparent false"));
    });
}

/// A call that ends while a hedged attempt is open resets that attempt.
#[test]
fn a_call_ended_with_a_hedge_open_resets_it() {
    rt::test(|| async {
        let (a, b) = (Fake::default(), Fake::default());
        let opens = Reopener::default();
        opens.then(Ok(b.stream()));
        let call = retrying_call(&a, hedging(2), &opens, 1 << 16);
        call.close_send();
        let headers = headers_of(&call);
        wait_until("the hedge is open", || b.head_polls() > 0).await;
        drop(headers);
        call.abort(Status::cancelled("the caller gave up"));
        assert_eq!(a.resets(), [Reset::Cancel]);
        assert_eq!(b.resets(), [Reset::Cancel]);
        let err = call.headers().await.unwrap_err();
        assert_eq!(err.code(), Code::Cancelled);
    });
}

/// A hedged attempt opened after the request ended is sent all of it, end
/// included; one that can't take it still answers, and can win.
#[test]
fn a_hedge_opened_after_the_request_gets_it_whole() {
    rt::test(|| async {
        for send_fails in [false, true] {
            let (a, b) = (Fake::default(), Fake::default());
            b.set(|w| w.send_fails = send_fails);
            let opens = Reopener::default();
            opens.then(Ok(b.stream()));
            let call = retrying_call(&a, hedging(2), &opens, 1 << 16);
            call.send_message(bytes("one")).await.unwrap();
            call.close_send();
            let headers = headers_of(&call);
            wait_until("the hedge is open", || b.head_polls() > 0).await;
            if send_fails {
                assert!(b.messages().is_empty());
                assert!(!b.ended());
            } else {
                assert_eq!(b.messages(), [bytes("one")]);
                assert!(b.ended());
            }
            b.answer();
            headers.await.unwrap().unwrap();
            let resets = a.resets();
            assert!(
                !resets.is_empty() && resets.iter().all(|r| *r == Reset::Cancel),
                "the first attempt lost: {resets:?}"
            );
        }
    });
}

/// A hedged attempt still opening doesn't hold up the others: the first
/// attempt can win meanwhile.
#[test]
fn a_hedge_still_opening_does_not_hold_up_the_first() {
    rt::test(|| async {
        let a = Fake::default();
        let opens = Reopener::default();
        let call = retrying_call(&a, hedging(2), &opens, 1 << 16);
        call.close_send();
        let headers = headers_of(&call);
        wait_until("the hedge is opening", || opens.opened() == 1).await;
        let polls = a.head_polls();
        a.set(|_| {});
        wait_until("the first attempt is polled again", || {
            a.head_polls() > polls
        })
        .await;
        a.answer();
        headers.await.unwrap().unwrap();
        assert!(a.resets().is_empty());
    });
}

/// A call that ends while a hedged attempt is still opening drops the
/// opening: there is no stream to reset yet.
#[test]
fn a_call_ended_with_a_hedge_opening_drops_it() {
    rt::test(|| async {
        let a = Fake::default();
        let opens = Reopener::default();
        let call = retrying_call(&a, hedging(2), &opens, 1 << 16);
        call.close_send();
        let headers = headers_of(&call);
        wait_until("the hedge is opening", || opens.opened() == 1).await;
        drop(headers);
        call.abort(Status::cancelled("the caller gave up"));
        assert_eq!(a.resets(), [Reset::Cancel]);
        let err = call.headers().await.unwrap_err();
        assert_eq!(err.code(), Code::Cancelled);
    });
}

/// An attempt that fails to open counts as a failed attempt: the last one
/// fails the call with its status.
#[test]
fn an_attempt_that_fails_to_open_fails_the_call() {
    rt::test(|| async {
        let a = Fake::default();
        let opens = Reopener::default();
        opens.then(Err(Status::unavailable("no connection")));
        let call = retrying_call(&a, retry(2), &opens, 1 << 16);
        call.close_send();
        a.fail(Status::unavailable("reset"));
        let err = call.headers().await.unwrap_err();
        assert_eq!(
            (err.code(), err.message()),
            (Code::Unavailable, "no connection")
        );
        assert_eq!(opens.previous(), ["1"]);
    });
}

/// A retry on a stream whose pick named labels tells them, and replays
/// a request still open, which then ends on it.
#[test]
fn a_retry_tells_its_labels_and_replays_the_open_request() {
    rt::test(|| async {
        let (a, b) = (Fake::default(), Fake::default());
        let opens = Reopener::default();
        opens.then(Ok(Labeled::wrap(b.stream(), locality("zone-b"), None)));
        let call = retrying_call(&a, retry(2), &opens, 1 << 16);
        let seen = Seen::default();
        call.add_tap(Box::new(Recorder(seen.clone())));
        call.send_message(bytes("one")).await.unwrap();
        let headers = headers_of(&call);
        a.fail(Status::unavailable("reset"));
        wait_until("the retry has the request", || {
            b.messages() == [bytes("one")]
        })
        .await;
        assert!(!b.ended());
        call.close_send();
        assert!(b.ended());
        b.answer();
        headers.await.unwrap().unwrap();
        assert!(seen.has("label grpc.lb.locality zone-b"));
        assert!(seen.has("attempt Unavailable transparent false"));
    });
}

/// A hedged attempt the server refused unprocessed is retried
/// transparently, and its retry can win.
#[test]
fn a_refused_hedge_is_retried_transparently() {
    rt::test(|| async {
        let (a, b, c) = (Fake::default(), Fake::default(), Fake::default());
        b.set(|w| w.refused = true);
        let opens = Reopener::default();
        opens.then(Ok(b.stream()));
        opens.then(Ok(c.stream()));
        let call = retrying_call(&a, hedging(2), &opens, 1 << 16);
        let seen = Seen::default();
        call.add_tap(Box::new(Recorder(seen.clone())));
        call.close_send();
        let headers = headers_of(&call);
        wait_until("the hedge is open", || b.head_polls() > 0).await;
        b.fail(Status::unavailable("refused"));
        wait_until("its transparent retry is open", || c.head_polls() > 0).await;
        c.answer();
        headers.await.unwrap().unwrap();
        let resets = a.resets();
        assert!(
            !resets.is_empty() && resets.iter().all(|r| *r == Reset::Cancel),
            "{resets:?}"
        );
        assert_eq!(opens.previous(), ["1", "1"]);
        assert!(seen.has("attempt Unavailable transparent true"));
    });
}

/// While a retry opens, what was queued for the failed attempt is dropped
/// (the replay buffer has it), new messages are only buffered, and one that
/// outgrows the buffer fails the call: the attempt it would commit to
/// isn't open to take the request.
#[test]
fn the_request_outgrows_the_buffer_while_the_retry_opens() {
    rt::test(|| async {
        let a = Fake::default();
        let opens = Reopener::default();
        let call = retrying_call(&a, retry(2), &opens, 64);
        call.queue_message(ToSend::Plain(bytes("queued")))
            .await
            .unwrap();
        let headers = headers_of(&call);
        a.fail(Status::unavailable("reset"));
        wait_until("the retry is opening", || opens.opened() == 1).await;
        call.flush().await.unwrap();
        call.send_message(bytes("buffered")).await.unwrap();
        assert!(a.chunks().is_empty(), "nothing went to the failed attempt");
        let err = call
            .send_message(Bytes::from(vec![0u8; 100]))
            .await
            .unwrap_err();
        let outgrew = "the request outgrew the retry buffer before an attempt could take it";
        assert_eq!((err.code(), err.message()), (Code::Unavailable, outgrew));
        drop(headers);
        let err = call.headers().await.unwrap_err();
        assert_eq!(err.message(), outgrew);
    });
}

/// A request that ends while no attempt is in flight ends on the retry,
/// replayed whole.
#[test]
fn a_request_ended_between_attempts_ends_on_the_retry() {
    rt::test(|| async {
        let (a, b) = (Fake::default(), Fake::default());
        let opens = Reopener::default();
        let call = retrying_call(&a, retry(2), &opens, 1 << 16);
        call.send_message(bytes("one")).await.unwrap();
        let headers = headers_of(&call);
        a.fail(Status::unavailable("reset"));
        wait_until("the retry is opening", || opens.opened() == 1).await;
        call.close_send();
        assert!(!a.ended(), "the failed attempt is not ended");
        opens.open_waiting(Ok(b.stream()));
        wait_until("the retry has the request", || b.ended()).await;
        assert_eq!(b.messages(), [bytes("one")]);
        b.answer();
        headers.await.unwrap().unwrap();
    });
}

/// A message the first attempt can't take is left to the retry, which
/// replays it.
#[test]
fn a_send_the_first_attempt_refuses_is_left_to_the_retry() {
    rt::test(|| async {
        let (a, b) = (Fake::default(), Fake::default());
        a.set(|w| w.capacity = Capacity::Closed);
        let opens = Reopener::default();
        opens.then(Ok(b.stream()));
        let call = retrying_call(&a, retry(2), &opens, 1 << 16);
        call.send_message(bytes("one")).await.unwrap();
        assert!(a.chunks().is_empty());
        call.close_send();
        a.fail(Status::unavailable("reset"));
        let headers = headers_of(&call);
        wait_until("the retry has the request", || b.ended()).await;
        assert_eq!(b.messages(), [bytes("one")]);
        b.answer();
        headers.await.unwrap().unwrap();
    });
}

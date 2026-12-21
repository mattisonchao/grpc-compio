use super::*;

// One stream.

/// A call's debug form names its deadline and status.
#[test]
fn debug_shows_the_deadline_and_status() {
    let call = call_on(&Fake::default());
    let text = format!("{call:?}");
    assert!(text.starts_with("ClientStream"), "{text}");
    assert!(text.contains("deadline: None"), "{text}");
    assert!(text.contains("status: None"), "{text}");
}

/// A trace handed to a call that has ended records the end at once.
#[test]
fn a_trace_given_after_the_end_records_it_at_once() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        fake.trailers_only(Code::Ok);
        call.headers().await.unwrap();
        call.trace(CallTrace::client("/test.Svc/Call", CallType::Unary));
        assert!(call.trailers().is_some());
    });
}

/// A message already compressed goes out with the compressed flag, past
/// the call's hooks, and counts on the socket; within the request limit.
#[test]
fn a_compressed_message_goes_out_flagged_past_the_hooks() {
    rt::test(|| async {
        let fake = Fake::default();
        let socket = Rc::new(SocketCounters::default());
        let mut options = options();
        options.socket = Some(socket.clone());
        options.max_request_len = Some(64);
        let call = ClientStream::new(fake.stream(), options);
        let seen = Seen::default();
        call.hook(Hook::new(&seen));
        call.add_tap(Box::new(Recorder(seen.clone())));
        call.send_compressed_message(Bytes::from_static(b"zz"))
            .await
            .unwrap();
        assert_eq!(
            fake.chunks(),
            [Bytes::from_static(&[1, 0, 0, 0, 2, b'z', b'z'])]
        );
        // No hook and no tap sees its plain bytes: they are never known.
        assert_eq!(seen.all(), ["sent 2"]);
        fake.respond(&[b"r"], Code::Ok);
        assert_eq!(call.message().await.unwrap().unwrap(), "r");
        let stats = socket.stats();
        assert_eq!((stats.messages_sent, stats.messages_received), (1, 1));
    });
}

/// A send after the request ended fails UNAVAILABLE.
#[test]
fn a_send_after_the_request_ended_fails_unavailable() {
    rt::test(|| async {
        let call = call_on(&Fake::default());
        call.close_send();
        let err = call
            .send_message(Bytes::from_static(b"x"))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(err.message(), "the call can't send any more");
    });
}

/// So does a compressed one.
#[test]
fn a_compressed_send_after_the_request_ended_fails_unavailable() {
    rt::test(|| async {
        let call = call_on(&Fake::default());
        call.close_send();
        let err = call
            .send_compressed_message(Bytes::from_static(b"x"))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
    });
}

/// A send on a call that failed fails with the call's status; aborting it
/// again changes nothing.
#[test]
fn a_send_on_a_failed_call_fails_with_its_status() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        let ended = call.abort(Status::internal("broken"));
        assert_eq!(ended.message(), "broken");
        let again = call.abort(Status::internal("again"));
        assert_eq!(again.message(), "broken", "the first end stays");
        assert_eq!(fake.resets(), [Reset::Cancel], "reset once");
        let err = call
            .send_message(Bytes::from_static(b"x"))
            .await
            .unwrap_err();
        assert_eq!((err.code(), err.message()), (Code::Internal, "broken"));
    });
}

/// Aborting a call that ended OK returns the abort's own status.
#[test]
fn aborting_a_call_that_ended_ok_returns_the_abort() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        fake.trailers_only(Code::Ok);
        call.headers().await.unwrap();
        let err = call.abort(Status::internal("could not decode"));
        assert_eq!(err.message(), "could not decode");
    });
}

/// The bytes buffered and the end of the stream follow what was read, for
/// the call and for its response source.
#[test]
fn buffered_bytes_and_the_end_follow_reading() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = Rc::new(call_on(&fake));
        fake.respond(&[b"one", b"two"], Code::Ok);
        call.headers().await.unwrap();
        assert_eq!(call.message().await.unwrap().unwrap(), "one");
        assert_eq!(call.buffered_bytes(), 8, "the second message, framed");
        assert!(!call.is_end_stream());
        let mut source = ResponseSource {
            stream: call.clone(),
            sender: None,
            deadline_timer: None,
        };
        assert_eq!(source.buffered(), 8);
        let two = poll_fn(|cx| source.poll_message(cx)).await.unwrap();
        assert_eq!(two.unwrap(), "two");
        assert!(
            poll_fn(|cx| source.poll_message(cx))
                .await
                .unwrap()
                .is_none()
        );
        assert!(source.is_end_stream());
        let trailers = poll_fn(|cx| source.poll_trailers(cx)).await.unwrap();
        assert!(trailers.is_some());
        // Every byte read went back to the server's window.
        assert_eq!(fake.0.borrow().released, 16);
    });
}

/// The trailers of a streaming call that failed are its error.
#[test]
fn the_trailers_of_a_failed_stream_are_its_error() {
    rt::test(|| async {
        let fake = Fake::default();
        let mut source = ResponseSource {
            stream: Rc::new(call_on(&fake)),
            sender: None,
            deadline_timer: None,
        };
        fake.respond(&[], Code::Internal);
        let err = poll_fn(|cx| source.poll_message(cx)).await.unwrap_err();
        assert_eq!(err.code(), Code::Internal);
        let err = poll_fn(|cx| source.poll_trailers(cx)).await.unwrap_err();
        assert_eq!(err.code(), Code::Internal);
    });
}

/// A call whose handle was cancelled fails CANCELLED when polled, and its
/// taps hear the cancel.
#[test]
fn a_cancelled_call_fails_cancelled_when_polled() {
    rt::test(|| async {
        let handle = CancellationHandle::default();
        let mut options = options();
        options.cancel = Some(handle.clone());
        let fake = Fake::default();
        let call = ClientStream::new(fake.stream(), options);
        let seen = Seen::default();
        call.add_tap(Box::new(Recorder(seen.clone())));
        handle.cancel();
        let err = poll_fn(|cx| call.poll_message(cx)).await.unwrap_err();
        assert_eq!(err.code(), Code::Cancelled);
        assert_eq!(seen.all(), ["cancel", "end Cancelled"]);
        assert_eq!(fake.resets(), [Reset::Cancel]);
    });
}

/// Cancelling a call that has ended changes nothing: no cancel is heard,
/// and the call keeps its status.
#[test]
fn a_cancel_after_the_end_keeps_the_status() {
    rt::test(|| async {
        let handle = CancellationHandle::default();
        let mut options = options();
        options.cancel = Some(handle.clone());
        let fake = Fake::default();
        let call = ClientStream::new(fake.stream(), options);
        let seen = Seen::default();
        call.add_tap(Box::new(Recorder(seen.clone())));
        fake.trailers_only(Code::Ok);
        call.headers().await.unwrap();
        handle.cancel();
        let status = call.message().await.unwrap_err();
        assert_eq!(status.code(), Code::Ok, "the call's own status");
        assert!(!seen.has("cancel"));
        // Only the end of the response stopped the request; the cancel sent nothing.
        assert_eq!(fake.resets(), [Reset::NoError]);
    });
}

/// A response that must hold one message fails INTERNAL with none or with
/// two.
#[test]
fn a_single_response_needs_exactly_one_message() {
    rt::test(|| async {
        let cases: [(&[&[u8]], &str); 2] = [
            (
                &[],
                "received no response message for a call that expects one",
            ),
            (
                &[b"a", b"b"],
                "received more than one response message for a call that expects one",
            ),
        ];
        for (messages, error) in cases {
            let fake = Fake::default();
            let call = call_on(&fake);
            fake.respond(messages, Code::Ok);
            let err = call.single_message_with(Ok).await.unwrap_err();
            assert_eq!((err.code(), err.message()), (Code::Internal, error));
        }
    });
}

/// Hooks, taps and end callbacks added after the end see only the end, at
/// once.
#[test]
fn what_is_added_after_the_end_sees_only_the_end() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        fake.trailers_only(Code::Ok);
        call.headers().await.unwrap();
        let seen = Seen::default();
        let ended = seen.clone();
        call.on_end_with_trailers(move |status, trailers| {
            ended.push(format!("on_end {:?} {}", status.code(), trailers.is_some()));
        });
        call.add_tap(Box::new(Recorder(seen.clone())));
        call.hook(Hook::new(&seen));
        assert_eq!(seen.all(), ["on_end Ok true", "end Ok", "hook end Ok"]);
    });
}

/// A stream the server cancelled once the deadline had passed ends the
/// call DEADLINE_EXCEEDED.
#[test]
fn a_cancel_past_the_deadline_is_deadline_exceeded() {
    rt::test(|| async {
        let fake = Fake::default();
        let mut options = options();
        options.deadline = Some(rt::now());
        let call = ClientStream::new(fake.stream(), options);
        fake.fail(Status::cancelled("reset by the server"));
        let err = call.headers().await.unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
    });
}

/// Asked again after a call ended OK, the headers are empty.
#[test]
fn headers_again_after_an_ok_end_are_empty() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        fake.trailers_only(Code::Ok);
        assert!(call.headers().await.unwrap().get("grpc-status").is_some());
        assert!(call.headers().await.unwrap().is_empty());
    });
}

/// A hook that panics on the response headers fails the call.
#[test]
fn a_panicking_response_headers_hook_fails_the_call() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        let seen = Seen::default();
        let mut hook = Hook::new(&seen);
        hook.panic_on_headers = true;
        call.hook(hook);
        fake.answer();
        let err = call.headers().await.unwrap_err();
        assert_eq!(err.code(), Code::Unknown);
        assert_eq!(fake.resets(), [Reset::Cancel]);
    });
}

/// A response that ends inside a message fails INTERNAL and resets the
/// stream as a protocol error.
#[test]
fn a_response_that_ends_inside_a_message_is_internal() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        fake.set(|w| {
            w.head = Some(Ok(head(false, HeaderMap::new())));
            w.body.push_back(frame(b"hello").slice(..6));
            w.body_ends = true;
        });
        let err = call.message().await.unwrap_err();
        assert_eq!(
            (err.code(), err.message()),
            (
                Code::Internal,
                "the response ended in the middle of a message"
            )
        );
        assert_eq!(fake.resets(), [Reset::ProtocolError]);
    });
}

/// A response that ends with no trailers is UNKNOWN, and no tap hears of
/// trailers.
#[test]
fn a_response_without_trailers_is_unknown() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        let seen = Seen::default();
        call.add_tap(Box::new(Recorder(seen.clone())));
        fake.set(|w| {
            w.head = Some(Ok(head(false, HeaderMap::new())));
            w.body_ends = true;
            w.trailers = Some(None);
        });
        let err = call.message().await.unwrap_err();
        assert_eq!(
            (err.code(), err.message()),
            (Code::Unknown, "the response ended without a grpc-status")
        );
        assert_eq!(seen.all(), ["end Unknown"]);
    });
}

/// A request queued as several pieces ends on the last one.
#[test]
fn a_request_of_several_pieces_ends_on_the_last() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        let big = Bytes::from(vec![7u8; 5000]);
        for _ in 0..2 {
            call.queue_message(ToSend::Plain(big.clone()))
                .await
                .unwrap();
        }
        call.close_send();
        assert_eq!(fake.chunks().len(), 2);
        assert_eq!(fake.messages(), [big.clone(), big]);
        assert!(fake.ended());
    });
}

/// A request whose end can't be sent stops there: later sends fail.
#[test]
fn a_request_whose_end_cannot_go_out_stops() {
    rt::test(|| async {
        let fake = Fake::default();
        fake.set(|w| w.send_fails = true);
        let call = call_on(&fake);
        call.queue_message(ToSend::Plain(Bytes::from_static(b"x")))
            .await
            .unwrap();
        call.close_send();
        assert!(!fake.ended());
        let err = call
            .send_message(Bytes::from_static(b"y"))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
    });
}

// The transport boundary's defaults and forwarding.

/// A stream whose pick named labels passes everything else to the stream it
/// wraps.
#[test]
fn a_labeled_stream_forwards_to_its_stream() {
    let fake = Fake::default();
    let mut located = Labeled::wrap(fake.stream(), locality("zone-a"), None);
    assert_eq!(
        located.labels().and_then(|l| l.get(LOCALITY_LABEL)),
        Some("zone-a")
    );
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(matches!(
        located.poll_capacity(&mut cx, 1),
        Poll::Ready(Ok(()))
    ));
    located
        .send_data(Chunk::raw(Bytes::from_static(b"a")))
        .unwrap();
    located
        .send_last_data(Chunk::raw(Bytes::from_static(b"b")))
        .unwrap();
    located.close_send();
    assert_eq!(fake.chunks(), ["a", "b"]);
    assert!(fake.ended());
    located.reset(Reset::NoError);
    assert_eq!(fake.resets(), [Reset::NoError]);
    assert!(located.poll_head(&mut cx, false).is_pending());
    fake.respond(&[b"m"], Code::Ok);
    assert!(matches!(
        located.poll_head(&mut cx, false),
        Poll::Ready(Ok(_))
    ));
    assert!(matches!(
        located.poll_data(&mut cx, false),
        Poll::Ready(Some(Ok(_)))
    ));
    assert!(matches!(
        located.poll_data(&mut cx, false),
        Poll::Ready(None)
    ));
    assert!(matches!(
        located.poll_trailers(&mut cx),
        Poll::Ready(Some(_))
    ));
    located.release_capacity(6);
    assert_eq!(fake.0.borrow().released, 6);
    fake.set(|w| w.refused = true);
    assert!(located.refused());
    // What the scripted stream doesn't say, the defaults answer.
    assert!(located.closed().is_none());
    assert!(located.peer().addr.is_none());
    assert!(located.target().is_none());
    // Without labels, the stream is not wrapped.
    assert!(
        Labeled::wrap(fake.stream(), OptionalLabels::default(), None)
            .labels()
            .is_none()
    );
}

/// A connection that says nothing more than it must.
struct Bare(Cell<bool>);

impl ClientTransport for Bare {
    fn is_ended(&self) -> bool {
        false
    }

    fn poll_ended(&self, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Pending
    }

    fn open(self: Rc<Self>, _head: Request<()>) -> OpenFuture {
        Box::pin(async { Err(Status::unimplemented("bare")) })
    }

    fn load(&self) -> usize {
        0
    }

    fn close(&self) {
        self.0.set(true);
    }
}

/// A transport's optional answers default to knowing nothing, and closing
/// with a status closes it.
#[test]
fn a_transport_defaults_to_knowing_nothing() {
    let bare = Bare(Cell::new(false));
    let Peer { addr, .. } = bare.peer();
    assert!(addr.is_none());
    assert_eq!(bare.stream_limit(), None);
    assert_eq!(bare.last_read(), None);
    assert!(!bare.send_ping());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(bare.poll_pong(&mut cx).is_pending());
    assert!(!bare.too_many_pings());
    assert_eq!(bare.goaway_code(), None);
    bare.close_with(Status::unavailable("going away"));
    assert!(bare.0.get());
}

/// A tap with no hooks of its own ignores every event.
#[test]
fn a_tap_ignores_events_by_default() {
    struct Silent;
    impl Tap for Silent {}
    let tap = Silent;
    let status = Status::unavailable("gone");
    tap.on_message_queued(b"m");
    tap.on_message_sent(1);
    tap.on_half_close();
    tap.on_headers(&MetadataMap::new());
    tap.on_message_received(b"m", 6);
    tap.on_trailers(&MetadataMap::new());
    tap.on_optional_label(LOCALITY_LABEL, "zone");
    tap.on_attempt_end(&status, false);
    tap.on_cancel();
    tap.on_end(&status, RetryStats::default());
}

// Calls through `Grpc`, on a service that hands out scripted calls.

#[derive(Clone)]
struct Scripted {
    fake: Fake,
    /// The call's end is made OK by a hook.
    end_ok: bool,
}

impl GrpcService for Scripted {
    async fn call(
        &self,
        _path: &str,
        _request: crate::Request<()>,
        _max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let call = call_on(&self.fake);
        if self.end_ok {
            let mut hook = Hook::new(&Seen::default());
            hook.end_ok = true;
            call.hook(hook);
        }
        Ok(call)
    }
}

type Codec = crate::codec::ProstCodec<(), ()>;

/// A unary response with no trailers that a hook ended OK has no trailing
/// metadata.
#[test]
fn a_unary_response_without_trailers_has_none() {
    rt::test(|| async {
        let fake = Fake::default();
        fake.set(|w| {
            w.head = Some(Ok(head(false, HeaderMap::new())));
            w.body.push_back(frame(b""));
            w.body_ends = true;
            w.trailers = Some(None);
        });
        let client = crate::client::Grpc::new(Scripted {
            fake: fake.clone(),
            end_ok: true,
        });
        let response = client
            .unary(crate::Request::new(()), "/test.Svc/Call", Codec::default())
            .await
            .unwrap();
        assert!(response.trailers().is_none());
        assert!(response.metadata().get("grpc-status").is_none());
    });
}

/// A client-streaming request stops once a flush finds the stream gone,
/// and the call still gets its response.
#[test]
fn a_request_stream_stops_when_a_flush_fails() {
    rt::test(|| async {
        use futures_util::StreamExt;

        let fake = Fake::default();
        fake.set(|w| w.capacity = Capacity::Closed);
        let client = crate::client::Grpc::new(Scripted {
            fake: fake.clone(),
            end_ok: false,
        });
        // One message, then one that never comes.
        let messages = futures_util::stream::iter([()]).chain(futures_util::stream::pending());
        fake.respond(&[b""], Code::Ok);
        let response = client
            .client_streaming(
                crate::Request::new(messages),
                "/test.Svc/Call",
                Codec::default(),
            )
            .await;
        assert!(response.is_ok());
        assert!(fake.chunks().is_empty(), "nothing could go out");
    });
}

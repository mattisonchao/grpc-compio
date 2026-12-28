use std::cell::RefCell;

use super::*;

#[test]
fn send_across_slots() {
    fn assert_send<T: Send>() {}
    assert_send::<Parcel>();
    assert_send::<crate::server::http2::H2ServerStream>();
    assert_send::<CallEnded>();
}

#[test]
fn no_hint_on_a_connection_steered_to_the_owner() {
    let (one, two) = (SlotId::new(1), SlotId::new(2));
    assert_eq!(hint(one, None), Some(one));
    assert_eq!(hint(one, Some(two)), Some(one));
    assert_eq!(hint(one, Some(one)), None);
}

#[test]
fn place_runs_owned_keys_here_and_moves_the_rest() {
    let (me, other) = (SlotId::new(0), SlotId::new(3));
    let key = RouteKey::from(9);
    assert!(matches!(
        place(me, key, me, None),
        Placed::Run { hint: Some(slot) } if slot == me
    ));
    assert!(matches!(
        place(me, key, me, Some(me)),
        Placed::Run { hint: None }
    ));
    let Placed::Move(owner) = place(me, key, other, Some(me)) else {
        panic!("another slot's key moves");
    };
    assert_eq!(
        (owner.key, owner.slot, owner.steered),
        (key, other, Some(me))
    );
}

/// A call already answered (an empty parcel) is gone wherever it lands.
#[test]
fn an_answered_call_is_gone_wherever_it_lands() {
    let slot = Slot::set(&[None, None]).remove(0);
    let mut routing = SlotRouting::default();
    assert!(matches!(routing.receive(Parcel(None)), Arrival::Gone));
    assert!(matches!(routing.settle(Parcel(None), None), Arrival::Gone));
    routing.set_slot(&slot, Lane::default());
    assert!(matches!(
        routing.settle(Parcel(None), Some(slot.id())),
        Arrival::Gone
    ));
    // Handing it on, or to a slot no server serves, drops it.
    forward(&slot, SlotId::new(1), Parcel(None));
    arrive((slot.set_id(), SlotId::new(1)), Parcel(None));
}

/// The accepting slot waits for a moved call to end, however often it
/// polls.
#[test]
fn a_moved_call_is_waited_for_until_it_ends() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Count(AtomicUsize);
    impl std::task::Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let count = Arc::new(Count(AtomicUsize::new(0)));
    let waker = std::task::Waker::from(count.clone());
    let mut cx = Context::from_waker(&waker);
    let (mut waiting, call_ended) = ended();
    assert!(Pin::new(&mut waiting).poll(&mut cx).is_pending());
    assert!(Pin::new(&mut waiting).poll(&mut cx).is_pending());
    drop(call_ended);
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    assert!(Pin::new(&mut waiting).poll(&mut cx).is_ready());
}

/// A slot's inbox closes as the slot ends: a call handed there afterwards
/// fails then, instead of waiting in an inbox whose drain task was cancelled
/// but not yet dropped.
#[test]
fn a_slots_inbox_closes_as_the_slot_ends() {
    let slot = Slot::set(&[None]).remove(0);
    crate::rt::block_on(async move {
        assert!(slot.send(|| {}).is_ok(), "open before the slot starts");
        let inbox = InboxHold::new(&slot);
        assert!(slot.send(|| {}).is_ok(), "open while it runs");
        drop(inbox);
        assert!(slot.send(|| {}).is_err(), "closed once it ended");
    });
}

/// The router reads the call's `:authority`, or its `Host` header when it
/// has none, and its service.
#[test]
fn the_router_sees_the_authority_and_service() {
    #[derive(Clone)]
    struct Nowhere;
    impl Placement for Nowhere {
        fn lookup(&self, _key: RouteKey) -> Lookup {
            Lookup::Here
        }
    }
    let seen = Rc::new(RefCell::new(Vec::new()));
    let mut routing = SlotRouting::default();
    routing.set_slot(&Slot::set(&[None]).remove(0), Lane::default());
    let record = seen.clone();
    routing.set_route(Nowhere, move |req: &RouteRequest<'_>| {
        let authority = req.authority().map(str::to_owned);
        record
            .borrow_mut()
            .push((authority, req.service().to_owned()));
        Route::Here
    });
    for (uri, host) in [
        ("http://a.example/pkg.Svc/M", None),
        ("/pkg.Svc/M", Some("b.example")),
        ("/pkg.Svc/M", None),
    ] {
        let mut request = http::Request::builder().uri(uri);
        if let Some(host) = host {
            request = request.header(http::header::HOST, host);
        }
        let (mut head, ()) = request.body(()).unwrap().into_parts();
        assert!(matches!(
            routing.route(&mut head, None),
            Routed::Placed(Placed::Run { hint: None })
        ));
        // The headers are back on the call.
        assert_eq!(
            head.headers.contains_key(http::header::HOST),
            host.is_some()
        );
    }
    let service = || "pkg.Svc".to_owned();
    assert_eq!(
        *seen.borrow(),
        vec![
            (Some("a.example".to_owned()), service()),
            (Some("b.example".to_owned()), service()),
            (None, service()),
        ]
    );
}

/// Takes a whole response in one piece, and fails anything sent in parts.
struct Whole(Arc<std::sync::atomic::AtomicUsize>);

impl ServerStream for Whole {
    fn poll_data(&mut self, _cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        Poll::Ready(None)
    }

    fn release_capacity(&mut self, _n: usize) {}

    fn poll_reset(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Pending
    }

    fn send_headers(&mut self, _head: Response<()>, _end: bool) -> Result<(), StreamGone> {
        Err(StreamGone)
    }

    fn poll_capacity(
        &mut self,
        _cx: &mut Context<'_>,
        _len: usize,
    ) -> Poll<Result<(), StreamGone>> {
        Poll::Ready(Err(StreamGone))
    }

    fn send_data(&mut self, _chunk: Chunk) -> Result<(), StreamGone> {
        Err(StreamGone)
    }

    fn send_trailers(&mut self, _trailers: HeaderMap) -> Result<(), StreamGone> {
        Err(StreamGone)
    }

    fn reset(&mut self, _code: u32) {}

    fn send_response(
        &mut self,
        _head: Response<()>,
        _body: Bytes,
        _head_only: bool,
    ) -> Result<(), StreamGone> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

/// A handed call's stream.
type HandedStream = Hinted<Box<dyn ServerStream + Send>>;

/// A handed call's stream on a [`Whole`] whose `Arc` the test keeps (so it
/// sees the stream dropped), the end the call's task keeps, and the
/// accepting slot's view of the call's end.
fn handed() -> (
    HandedStream,
    Arc<std::sync::atomic::AtomicUsize>,
    EndsWithTask,
    Ended,
) {
    let (waiting, call_ended) = ended();
    let kept = Arc::default();
    let end = HandedEnd::new(call_ended);
    let with_task = EndsWithTask(end.clone());
    let inner = Box::new(Whole(Arc::clone(&kept)));
    let stream = Hinted::handed(inner, Some(SlotId::new(1)), end);
    (stream, kept, with_task, waiting)
}

/// A call handed here drops its stream, and tells the slot that accepted it
/// that it ended, with its response's last frame (trailers, a Trailers-Only
/// block or a reset), sent or not, and not before.
#[test]
fn a_handed_call_ends_with_its_last_frame() {
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let message = || Chunk::raw(Bytes::from_static(b"m"));
    let mut ends = |last: &dyn Fn(&mut HandedStream)| -> HandedStream {
        let (mut stream, kept, with_task, mut waiting) = handed();
        assert!(stream.send_headers(Response::new(()), false).is_err());
        assert!(stream.send_data(message()).is_err());
        assert!(Pin::new(&mut waiting).poll(&mut cx).is_pending());
        assert_eq!(Arc::strong_count(&kept), 2, "the stream is kept until then");
        last(&mut stream);
        assert!(Pin::new(&mut waiting).poll(&mut cx).is_ready());
        assert_eq!(Arc::strong_count(&kept), 1, "the stream dropped with it");
        // The task's end then finds the call ended.
        drop(with_task);
        stream
    };
    ends(&|stream: &mut HandedStream| assert!(stream.send_trailers(HeaderMap::new()).is_err()));
    ends(&|stream: &mut HandedStream| {
        assert!(stream.send_headers(Response::new(()), true).is_err());
    });
    ends(&|stream: &mut HandedStream| stream.reset(8));
    let mut stream = ends(&|stream: &mut HandedStream| {
        // Not the end: the second message.
        assert!(stream.send_data(message()).is_err());
        assert!(stream.send_trailers(HeaderMap::new()).is_err());
    });
    // What stays reads an ended request, and sends nothing.
    assert!(matches!(stream.poll_data(&mut cx), Poll::Ready(None)));
    stream.release_capacity(1);
    assert!(stream.poll_reset(&mut cx).is_ready());
    assert!(matches!(
        stream.poll_capacity(&mut cx, 1),
        Poll::Ready(Err(StreamGone))
    ));
    assert!(stream.send_headers(Response::new(()), false).is_err());
    assert!(stream.send_data(message()).is_err());
    assert!(stream.send_trailers(HeaderMap::new()).is_err());
    stream.reset(8);
}

/// A handed call that sends no last frame (its client reset it), or a
/// shielded one (its handler may run on after its last frame), ends with
/// its task, not with its stream.
#[test]
fn a_handed_call_without_a_last_frame_or_shielded_ends_with_its_task() {
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let (stream, _, with_task, mut waiting) = handed();
    drop(stream);
    assert!(Pin::new(&mut waiting).poll(&mut cx).is_pending());
    drop(with_task);
    assert!(Pin::new(&mut waiting).poll(&mut cx).is_ready());

    let (mut stream, kept, with_task, mut waiting) = handed();
    stream.shield();
    assert!(stream.send_trailers(HeaderMap::new()).is_err());
    assert!(Pin::new(&mut waiting).poll(&mut cx).is_pending());
    assert_eq!(Arc::strong_count(&kept), 2, "the call keeps its stream");
    drop(stream);
    assert!(Pin::new(&mut waiting).poll(&mut cx).is_pending());
    drop(with_task);
    assert!(Pin::new(&mut waiting).poll(&mut cx).is_ready());

    // A call run where it arrived has nothing to end; a stream of its own
    // takes no note of the shield.
    let mut local = Hinted::new(Whole(Arc::default()), None);
    local.shield();
    assert!(local.send_trailers(HeaderMap::new()).is_err());
    ServerStream::shield(&mut Whole(Arc::default()));
}

/// A boxed stream (a call between slots) sends a whole response as its
/// stream does, not in parts.
#[test]
fn a_boxed_stream_sends_a_whole_response_whole() {
    let sent = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut boxed: Box<dyn ServerStream + Send> = Box::new(Whole(sent.clone()));
    let response = Response::new(());
    ServerStream::send_response(&mut boxed, response, Bytes::from_static(b"x"), false).unwrap();
    assert_eq!(sent.load(std::sync::atomic::Ordering::SeqCst), 1);
}

use super::*;

#[test]
fn send_across_slots() {
    fn assert_send<T: Send>() {}
    assert_send::<Parcel>();
    assert_send::<crate::server::http2::H2ServerStream>();
    assert_send::<CallEnded>();
}

/// A server that took its slot between `check_free` and `serve` (on
/// another thread) fails the later one in `serve` itself.
#[test]
fn serve_fails_on_a_slot_claimed_since_the_check() {
    let slot = Slot::group(2).nth(1).unwrap();
    let mut routing = SlotRouting::default();
    assert!(routing.check_free().is_ok(), "no slot, nothing to claim");
    assert!(matches!(routing.serve(|_| {}), Ok(None)));
    routing.set_slot(&slot);
    // The lane is known once the server has its listener.
    routing.set_lane(Lane::Port(7));
    assert!(routing.check_free().is_ok());
    let held = slot.slot_group().claim(slot.id(), Lane::Port(7)).unwrap();
    for result in [routing.check_free(), routing.serve(|_| {}).map(drop)] {
        match result {
            Err(Error::Config(message)) => assert_eq!(
                message,
                "slot 1 of this group already has a server on port 7; give each server of a slot its own port"
            ),
            other => panic!("expected Error::Config, got {other:?}"),
        }
    }
    drop(held);
    assert!(routing.check_free().is_ok());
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
    let slot = Slot::group(2).next().unwrap();
    let mut routing = SlotRouting::default();
    assert!(matches!(routing.receive(Parcel(None)), Arrival::Gone));
    assert!(matches!(routing.settle(Parcel(None), None), Arrival::Gone));
    routing.set_slot(&slot);
    assert!(matches!(
        routing.settle(Parcel(None), Some(slot.id())),
        Arrival::Gone
    ));
    // Handing it on, or to a slot no server serves, drops it.
    forward(&slot, SlotId::new(1), Parcel(None));
    arrive(slot.slot_group().id(), SlotId::new(1), Parcel(None));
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
    let waker = Waker::from(count.clone());
    let mut cx = Context::from_waker(&waker);
    let (mut waiting, call_ended) = ended();
    assert!(Pin::new(&mut waiting).poll(&mut cx).is_pending());
    assert!(Pin::new(&mut waiting).poll(&mut cx).is_pending());
    drop(call_ended);
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    assert!(Pin::new(&mut waiting).poll(&mut cx).is_ready());
}

/// A server that stops serving its slot closes the slot's inbox at once:
/// a call handed there afterwards fails then, instead of waiting in an
/// inbox whose drain task was cancelled but not yet dropped.
#[test]
fn a_slot_inbox_closes_when_its_server_stops() {
    let slot = Slot::group(2).nth(1).unwrap();
    let mut routing = SlotRouting::default();
    routing.set_slot(&slot);
    crate::rt::block_on(async move {
        let handle = slot.slot_group().handle(slot.id());
        let serving = routing.serve(|_| {}).unwrap().expect("a slot to serve");
        assert!(handle.send(|| {}).is_ok(), "open while served");
        drop(serving);
        assert!(handle.send(|| {}).is_err(), "closed once serving ends");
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
    routing.set_slot(&Slot::group(1).next().expect("a group of one slot"));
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

/// A slot whose last server stopped, and so closed its inbox, takes
/// hand-offs again once a server serves it again.
#[test]
fn a_slot_served_again_opens_its_inbox_again() {
    let slot = Slot::group(2).nth(1).unwrap();
    let mut routing = SlotRouting::default();
    routing.set_slot(&slot);
    routing.set_lane(Lane::Port(7));
    crate::rt::block_on(async move {
        let handle = slot.slot_group().handle(slot.id());
        let first = routing.serve(|_| {}).unwrap().expect("a slot to serve");
        drop(first);
        assert!(handle.send(|| {}).is_err(), "closed while nothing serves");
        let again = routing.serve(|_| {}).unwrap().expect("a slot to serve");
        assert!(handle.send(|| {}).is_ok(), "open again");
        drop(again);
    });
}

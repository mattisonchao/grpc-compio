use super::*;

#[test]
fn send_across_cores() {
    fn assert_send<T: Send>() {}
    assert_send::<Parcel>();
    assert_send::<crate::server::http2::H2ServerStream>();
    assert_send::<CallEnded>();
}

/// A server that took its core between `check_free` and `serve` (on
/// another thread) fails the later one in `serve` itself.
#[test]
fn serve_fails_on_a_core_claimed_since_the_check() {
    let core = Core::group(2).nth(1).unwrap();
    let mut routing = CoreRouting::default();
    assert!(routing.check_free().is_ok(), "no core, nothing to claim");
    assert!(matches!(routing.serve(|_| {}), Ok(None)));
    routing.set_core(&core);
    assert!(routing.check_free().is_ok());
    let held = core.core_group().claim(core.id()).unwrap();
    for result in [routing.check_free(), routing.serve(|_| {}).map(drop)] {
        match result {
            Err(Error::Config(message)) => assert_eq!(
                message,
                "core 1 of this group already has a server; give each server its own core"
            ),
            other => panic!("expected Error::Config, got {other:?}"),
        }
    }
    drop(held);
    assert!(routing.check_free().is_ok());
}

#[test]
fn no_hint_on_a_connection_steered_to_the_owner() {
    let (one, two) = (CoreId::new(1), CoreId::new(2));
    assert_eq!(hint(one, None), Some(one));
    assert_eq!(hint(one, Some(two)), Some(one));
    assert_eq!(hint(one, Some(one)), None);
}

#[test]
fn place_runs_owned_keys_here_and_moves_the_rest() {
    let (me, other) = (CoreId::new(0), CoreId::new(3));
    let key = RouteKey::from(9);
    assert!(matches!(
        place(me, key, me, None),
        Placed::Run { hint: Some(core) } if core == me
    ));
    assert!(matches!(
        place(me, key, me, Some(me)),
        Placed::Run { hint: None }
    ));
    let Placed::Move(owner) = place(me, key, other, Some(me)) else {
        panic!("another core's key moves");
    };
    assert_eq!(
        (owner.key, owner.core, owner.steered),
        (key, other, Some(me))
    );
}

/// A call already answered (an empty parcel) is gone wherever it lands.
#[test]
fn an_answered_call_is_gone_wherever_it_lands() {
    let core = Core::group(2).next().unwrap();
    let mut routing = CoreRouting::default();
    assert!(matches!(routing.receive(Parcel(None)), Arrival::Gone));
    assert!(matches!(routing.settle(Parcel(None), None), Arrival::Gone));
    routing.set_core(&core);
    assert!(matches!(
        routing.settle(Parcel(None), Some(core.id())),
        Arrival::Gone
    ));
    // Handing it on, or to a core no server serves, drops it.
    forward(core.core_group(), CoreId::new(1), Parcel(None));
    arrive(core.core_group().id(), CoreId::new(1), Parcel(None));
}

/// The accepting core waits for a moved call to end, however often it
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

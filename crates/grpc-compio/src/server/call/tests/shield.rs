//! A call's `Drive` with and without a shield, when a send finds the client
//! gone before the transport reports a reset.

use std::cell::Cell;
use std::future::{Future, poll_fn};
use std::pin::pin;

use super::*;
use crate::server::Shield;
use crate::server::call::drive;
use crate::server::stop::CallStop;

/// A handler that queues a message, waits for its token (for ever without
/// one), then sends again and notes the code that send failed with.
fn sends_twice(
    state: &Rc<RefCell<CallState<Fake>>>,
    caller: Option<crate::server::CallerGone>,
    after: &Rc<Cell<Option<Code>>>,
) -> impl Future<Output = Status> + use<> {
    let (state, after) = (state.clone(), after.clone());
    async move {
        let mut message = Some(ToSend::Plain(Bytes::from_static(b"m")));
        poll_fn(|cx| state.borrow_mut().poll_send(cx, &mut message))
            .await
            .unwrap();
        match caller {
            Some(caller) => caller.gone().await,
            None => std::future::pending().await,
        }
        let mut late = Some(ToSend::Plain(Bytes::from_static(b"late")));
        let sent = poll_fn(|cx| state.borrow_mut().poll_send(cx, &mut late)).await;
        after.set(sent.err().map(|status| status.code()));
        Status::ok("")
    }
}

/// The client is gone as the message goes out: the call ends CANCELLED for
/// it, and the shielded handler runs on to its end, its next send failing.
#[test]
fn a_shielded_handler_runs_on_after_a_send_found_its_client_gone() {
    let fake = Fake::default();
    fake.0.borrow_mut().no_capacity = true;
    let state = Rc::new(RefCell::new(call(&fake)));
    let stop = CallStop::default();
    let shield = Shield::new(stop.shield());
    let caller = shield.caller.clone();
    let after = Rc::default();
    let mut cx = noop();
    {
        let handler = sends_twice(&state, Some(caller.clone()), &after);
        let mut drive = pin!(drive(
            state.clone(),
            None,
            (stop.watch(), Some(shield)),
            handler
        ));
        let Poll::Ready(Outcome::Done(status)) = drive.as_mut().poll(&mut cx) else {
            panic!("the handler ran to its end");
        };
        assert_eq!(status.code(), Code::Ok);
        assert!(caller.is_gone());
        assert_eq!(after.get(), Some(Code::Cancelled));
        let sent = fake.0.borrow().sent.clone();
        assert_eq!(sent.as_deref(), Some("1"), "CANCELLED, as unshielded");
        assert!(
            stop.poll_shielded(&mut cx).is_pending(),
            "until the drive goes"
        );
    }
    assert!(stop.poll_shielded(&mut cx).is_ready());
}

/// Without a shield, the same call ends there, its handler dropped.
#[test]
fn an_unshielded_handler_ends_with_its_call_when_a_send_found_the_client_gone() {
    let fake = Fake::default();
    fake.0.borrow_mut().no_capacity = true;
    let state = Rc::new(RefCell::new(call(&fake)));
    let stop = CallStop::default();
    let after = Rc::default();
    let handler = sends_twice(&state, None, &after);
    let mut drive = pin!(drive(state.clone(), None, (stop.watch(), None), handler));
    let Poll::Ready(Outcome::Lost(status)) = drive.as_mut().poll(&mut noop()) else {
        panic!("the call ended as its client was lost");
    };
    assert_eq!(status.code(), Code::Cancelled);
    assert_eq!(after.get(), None, "the handler never went on");
    state.borrow_mut().finish(Outcome::Lost(status));
    assert_eq!(fake.0.borrow().sent.as_deref(), Some("1"));
}

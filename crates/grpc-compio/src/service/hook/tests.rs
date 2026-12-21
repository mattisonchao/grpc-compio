use std::cell::RefCell;
use std::rc::Rc;

use super::*;
use crate::Code;

/// Appends its name and what it saw to a shared log.
struct Log(&'static str, Rc<RefCell<Vec<String>>>);

impl CallHook for Log {
    fn on_request(&self, message: Bytes) -> Result<Bytes, Status> {
        self.1.borrow_mut().push(format!("{} req", self.0));
        Ok([&message[..], self.0.as_bytes()].concat().into())
    }

    fn on_response(&self, message: Bytes) -> Result<Bytes, Status> {
        self.1.borrow_mut().push(format!("{} resp", self.0));
        Ok([&message[..], self.0.as_bytes()].concat().into())
    }

    fn on_end(&self, status: &mut Status) {
        self.1
            .borrow_mut()
            .push(format!("{} end {:?}", self.0, status.code()));
    }
}

struct Panics;

impl CallHook for Panics {
    fn on_request(&self, _: Bytes) -> Result<Bytes, Status> {
        panic!("on_request");
    }

    fn on_end(&self, _: &mut Status) {
        panic!("on_end");
    }
}

fn two(log: &Rc<RefCell<Vec<String>>>) -> Hooks {
    let mut hooks = Hooks::default();
    hooks.push(Box::new(Log("a", log.clone())));
    hooks.push(Box::new(Log("b", log.clone())));
    hooks
}

#[test]
fn requests_go_outer_first_and_responses_inner_first() {
    let log = Rc::default();
    let mut hooks = two(&log);
    assert_eq!(hooks.request(Bytes::from("m")).unwrap(), "mab");
    assert_eq!(hooks.response(Bytes::from("m")).unwrap(), "mba");
    hooks.end(&mut Status::ok(""));
    assert_eq!(
        *log.borrow(),
        ["a req", "b req", "b resp", "a resp", "b end Ok", "a end Ok"]
    );
}

#[test]
fn the_end_runs_once_and_on_drop() {
    let log: Rc<RefCell<Vec<String>>> = Rc::default();
    let mut hooks = two(&log);
    hooks.end(&mut Status::ok(""));
    hooks.end(&mut Status::internal(""));
    drop(hooks);
    assert_eq!(log.borrow().len(), 2);

    drop(two(&log));
    assert_eq!(log.borrow()[2..], ["b end Cancelled", "a end Cancelled"]);
}

#[test]
fn a_panic_becomes_unknown() {
    let mut hooks = Hooks::default();
    hooks.push(Box::new(Panics));
    let err = hooks.request(Bytes::from("m")).unwrap_err();
    assert_eq!(err.code(), Code::Unknown);
    assert_eq!(err.message(), HANDLER_PANICKED);
    let mut status = Status::ok("");
    hooks.end(&mut status);
    assert_eq!(status.code(), Code::Unknown);
    assert_eq!(
        panic_message(hooks.take_panic().unwrap().as_ref()),
        "on_request"
    );
}

/// A hook that panics is logged, and its first payload kept.
#[test]
fn a_panicking_hook_is_logged_and_kept() {
    let mut slot = None;
    crate::test_support::keep_a_second_dispatcher();
    let status = tracing::subscriber::with_default(super::super::service_tests::Everything, || {
        guard::<()>(&mut slot, || panic!("the hook panicked"))
    })
    .unwrap_err();
    assert_eq!(status.code(), Code::Unknown);
    assert_eq!(status.message(), HANDLER_PANICKED);
    let payload = slot.unwrap();
    assert_eq!(panic_message(payload.as_ref()), "the hook panicked");
}

//! Request and Response, without `Send`.

use grpc_compio::{Request, Response};
use std::{rc::Rc, time::Duration};

#[test]
fn request_holds_non_send_message() {
    let r = Request::new(Rc::new(5u8));
    assert_eq!(**r.get_ref(), 5);
    let resp = Response::new(Rc::new("ok"));
    assert_eq!(**resp.get_ref(), "ok");
}

#[test]
fn set_timeout_writes_grpc_timeout_metadata() {
    // tonic's rule: the most precise unit that fits in 8 digits.
    let mut r = Request::new(());
    r.set_timeout(Duration::from_millis(1500));
    assert_eq!(r.metadata().get("grpc-timeout").unwrap(), "1500000u");
    r.set_timeout(Duration::from_secs(200_000));
    assert_eq!(r.metadata().get("grpc-timeout").unwrap(), "200000S");
}

#[test]
fn wait_for_ready_defaults_off() {
    let mut r = Request::new(());
    assert!(!r.wait_for_ready());
    r.set_wait_for_ready(true);
    assert!(r.wait_for_ready());
}

#[test]
fn server_side_fields_absent_on_new_request() {
    let r = Request::new(());
    assert!(r.deadline().is_none());
    assert!(r.remote_addr().is_none());
    assert!(r.local_addr().is_none());
}

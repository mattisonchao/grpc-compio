use super::*;
use std::pin::pin;
use std::task::{Context, Wake, Waker};

#[test]
fn timeout_uses_finest_unit_that_fits_eight_digits() {
    let cases = [
        (Duration::ZERO, "0n"),
        (Duration::from_nanos(99_999_999), "99999999n"),
        (Duration::from_nanos(100_000_000), "100000u"),
        (Duration::from_nanos(100_000_999), "100000u"),
        (Duration::from_secs(99), "99000000u"),
        (Duration::from_secs(100), "100000m"),
        (Duration::from_secs(100_000), "100000S"),
        (Duration::from_secs(100_000_000), "1666666M"),
        (Duration::from_secs(6_000_000_000), "1666666H"),
        (Duration::MAX, "99999999H"),
    ];
    for (timeout, want) in cases {
        assert_eq!(encode_timeout(timeout), want, "{timeout:?}");
    }
}

#[test]
fn set_timeout_writes_the_header() {
    let mut request = Request::new(());
    request.set_timeout(Duration::from_micros(1500));
    assert_eq!(request.metadata().get("grpc-timeout").unwrap(), "1500000n");
}

#[test]
fn from_http_moves_headers_and_extensions() {
    #[derive(Clone, PartialEq, Debug)]
    struct Tag(u8);

    let mut http = http::Request::new("body");
    http.headers_mut()
        .insert("user-agent", http::HeaderValue::from_static("probe/0.1"));
    http.extensions_mut().insert(Tag(9));

    let request = Request::from_http(http).map(str::len);
    assert_eq!(request.metadata().get("user-agent").unwrap(), "probe/0.1");
    assert_eq!(request.extensions().get::<Tag>(), Some(&Tag(9)));
    let (metadata, extensions, len) = request.into_parts();
    assert_eq!(len, 4);
    let again = Request::from_parts(metadata, extensions, len);
    assert_eq!(again.metadata().len(), 1);
}

/// What a server notes of a call to `authority` that must finish by
/// `deadline`.
fn arrived(deadline: Option<Instant>, authority: Option<&str>) -> CallArrived {
    CallArrived {
        at: Instant::now(),
        deadline,
        authority: authority.map(|a| a.parse().expect("an authority")),
        handed_off: false,
    }
}

#[test]
fn options_default_off() {
    let mut request = Request::new(0u8);
    assert!(!request.wait_for_ready());
    assert!(request.deadline().is_none());
    assert!(request.local_addr().is_none());
    assert!(request.remote_addr().is_none());

    request.set_wait_for_ready(true);
    assert!(request.wait_for_ready());
    request.set_wait_for_ready(false);
    assert!(!request.wait_for_ready());

    let at = Instant::now();
    request.extensions_mut().insert(arrived(Some(at), None));
    assert_eq!(request.deadline(), Some(at));

    let remote = "10.1.2.3:4444".parse().unwrap();
    assert!(request.auth_info().is_none());
    request.extensions_mut().insert(ConnectInfo {
        local: None,
        remote: Some(remote),
        auth: crate::credentials::AuthInfo::TLS,
        ..ConnectInfo::default()
    });
    assert_eq!(request.remote_addr(), Some(remote));
    assert_eq!(request.auth_info(), Some(crate::credentials::AuthInfo::TLS));
    assert!(request.local_addr().is_none());
}

struct CountWakes(std::sync::atomic::AtomicUsize);

impl Wake for CountWakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn handles_from_one_request_share_state() {
    let mut request = Request::new(());
    let first = request.cancellation_handle();
    let second = request.cancellation_handle();
    assert!(!first.is_cancelled());

    let counter = Arc::new(CountWakes(0.into()));
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    let mut wait = pin!(first.cancelled());
    assert!(wait.as_mut().poll(&mut cx).is_pending());

    second.cancel();
    assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    assert!(wait.as_mut().poll(&mut cx).is_ready());

    let stored = request.remove_cancellation_handle().unwrap();
    assert!(stored.is_cancelled());
    assert!(request.remove_cancellation_handle().is_none());
}

#[test]
fn cancel_works_across_threads() {
    let handle = CancellationHandle::default();
    let remote = handle.clone();
    std::thread::spawn(move || remote.cancel()).join().unwrap();
    assert!(handle.is_cancelled());
}

#[test]
fn propagation_options_default_to_both() {
    let options = PropagationOptions::new();
    assert_eq!(options, PropagationOptions::default());
    assert!(options.is_deadline_propagated());
    assert!(options.is_cancellation_propagated());
    let none = options.deadline(false).cancellation(false);
    assert!(!none.is_deadline_propagated());
    assert!(!none.is_cancellation_propagated());
}

#[test]
fn propagating_from_a_client_request_takes_nothing() {
    let mut child = Request::new(());
    child.propagate_from(&Request::new(1));
    let taken = child.propagated().unwrap();
    assert!(taken.deadline.is_none());
    assert!(taken.call.is_none());
}

#[test]
fn propagating_takes_what_the_options_say() {
    let at = Instant::now();
    let mut parent = Request::new(());
    parent.extensions_mut().insert(arrived(Some(at), None));
    parent.extensions_mut().insert(ParentCall::default());
    let mut child = Request::new(());
    child.propagate_from(&parent);
    assert_eq!(child.propagated().unwrap().deadline, Some(at));
    assert!(child.propagated().unwrap().call.is_some());
    let only_cancel = PropagationOptions::new().deadline(false);
    child.propagate_from_with(&parent, only_cancel);
    assert!(child.propagated().unwrap().deadline.is_none());
    assert!(child.propagated().unwrap().call.is_some());
    let only_deadline = PropagationOptions::new().cancellation(false);
    child.propagate_from_with(&parent, only_deadline);
    assert_eq!(child.propagated().unwrap().deadline, Some(at));
    assert!(child.propagated().unwrap().call.is_none());
}

#[test]
fn a_cancelled_parent_cancels_its_live_children_and_refuses_new_ones() {
    let parent = ParentCall::default();
    let live = CancellationHandle::default();
    assert!(parent.adopt(&live));
    // Ended children are dropped as the list grows.
    for _ in 0..16 {
        assert!(parent.adopt(&CancellationHandle::default()));
    }
    assert!(parent.children().handles.len() < 16);
    parent.cancel();
    assert!(live.is_cancelled());
    assert!(parent.children().handles.is_empty());
    assert!(!parent.adopt(&CancellationHandle::default()));
}

/// A server's received authority answers `authority()` without becoming
/// the authority of a client call the request is passed on to;
/// `set_authority` replaces it.
#[test]
fn a_received_authority_is_not_the_authority_of_a_passed_on_call() {
    let mut request = Request::new(());
    let received = arrived(None, Some("example.com:6648"));
    request.extensions_mut().insert(received);
    assert_eq!(
        request.authority().map(|a| a.as_str()),
        Some("example.com:6648")
    );
    assert!(request.extensions().get::<CallAuthority>().is_none());

    request.set_authority("upstream:1".parse().expect("an authority"));
    assert_eq!(request.authority().map(|a| a.as_str()), Some("upstream:1"));
}

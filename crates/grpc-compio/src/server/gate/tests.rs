use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Wake;

struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn a_drain_wakes_its_connections_once_with_the_grace() {
    let drain = Drain::new();
    let count = Arc::new(Count(AtomicUsize::new(0)));
    let waker = Waker::from(count.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(drain.0.poll_fired(&mut cx).is_pending());
    assert!(drain.0.poll_fired(&mut cx).is_pending());
    assert_eq!(drain.0.wakers.borrow().len(), 1, "one waker per task");
    drain.fire(Some(Duration::from_secs(3)));
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    assert!(drain.is_fired());
    drain.fire(None);
    assert_eq!(
        drain.0.poll_fired(&mut cx),
        Poll::Ready(Some(Duration::from_secs(3)))
    );
}

#[test]
fn admissions() {
    assert!(Admission::refuse().refused);
    let a = Admission::serve().plaintext().drain_on(&Drain::new());
    assert!(!a.refused);
    assert!(matches!(a.tls, TlsChoice::Plaintext));
    assert!(a.drain.is_some());
    let call_filter: Rc<dyn CallFilter> = Rc::new(|_: &IncomingCall<'_>| Ok(()));
    assert!(Admission::serve().call_filter(call_filter).filter.is_some());
}

/// Admissions and drains print what they hold.
#[test]
fn admissions_and_drains_print_what_they_hold() {
    let drain = Drain::new();
    let printed = format!("{:?}", Admission::refuse().drain_on(&drain));
    assert!(printed.starts_with("Admission { refused: true, filter: false, drain: true"));
    drain.fire(Some(Duration::from_secs(2)));
    assert_eq!(format!("{drain:?}"), "Drain { fired: Some(Some(2s)) }");
}

/// A call reads its authority from `host` when the URI has none, and its
/// addresses, security and client certificates from the connection.
#[test]
fn an_incoming_call_reads_the_connection() {
    let (mut head, ()) = http::Request::builder()
        .uri("/pkg.Svc/Call")
        .header("host", "by-host:1")
        .body(())
        .unwrap()
        .into_parts();
    let bare = IncomingCall::new(&head);
    assert_eq!(bare.authority(), Some("by-host:1"));
    assert_eq!(bare.local_addr(), None);
    assert_eq!(bare.auth_info(), None);
    #[cfg(feature = "tls")]
    assert!(bare.peer_certs().is_none());
    let local: SocketAddr = "127.0.0.1:50051".parse().unwrap();
    head.extensions.insert(ConnectInfo {
        local: Some(local),
        remote: None,
        auth: crate::credentials::AuthInfo::INSECURE,
        ..ConnectInfo::default()
    });
    #[cfg(feature = "tls")]
    {
        let cert = crate::transport::CertificateDer::from(vec![1, 2, 3]);
        let chain = std::sync::Arc::new(vec![cert]);
        head.extensions
            .insert(crate::request::PeerCertificates(chain));
    }
    let call = IncomingCall::new(&head);
    assert_eq!(call.local_addr(), Some(local));
    assert_eq!(
        call.auth_info(),
        Some(crate::credentials::AuthInfo::INSECURE)
    );
    #[cfg(feature = "tls")]
    assert_eq!(call.peer_certs().unwrap()[0].as_ref(), [1, 2, 3]);
}

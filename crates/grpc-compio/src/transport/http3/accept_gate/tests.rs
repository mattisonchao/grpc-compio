//! The accept gate: against an accept that queues a waker per pending poll,
//! as compio-quic's do, and on real compio-quic connections.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::AtomicUsize;

use bytes::Bytes;

use super::*;
use crate::rt;

/// A task that counts its wakes; the clones of its waker that others hold
/// show in its `Arc`'s count.
#[derive(Default)]
pub(crate) struct Task {
    wakes: AtomicUsize,
}

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::Relaxed);
    }
}

impl Task {
    pub(crate) fn wakes(&self) -> usize {
        self.wakes.load(Ordering::Relaxed)
    }
}

/// How many clones of `task`'s waker others hold, besides `waker` itself.
pub(crate) fn held(task: &Arc<Task>) -> usize {
    Arc::strong_count(task) - 2
}

/// An accept as compio-quic's: each pending poll queues the caller's waker,
/// and an arrival wakes and drops them all.
#[derive(Default)]
struct Queue {
    ready: RefCell<Vec<u32>>,
    parked: RefCell<Vec<Waker>>,
}

impl Queue {
    fn poll_accept(&self, cx: &mut Context<'_>) -> Poll<u32> {
        if let Some(item) = self.ready.borrow_mut().pop() {
            return Poll::Ready(item);
        }
        self.parked.borrow_mut().push(cx.waker().clone());
        Poll::Pending
    }

    fn arrive(&self, item: u32) {
        self.ready.borrow_mut().push(item);
        let parked = std::mem::take(&mut *self.parked.borrow_mut());
        for waker in parked {
            waker.wake();
        }
    }
}

/// Polled over and over while nothing arrives, as a task woken for other
/// work polls it, the accept holds one waker; an arrival still wakes the
/// task and is accepted on its next poll.
#[test]
fn an_accept_polled_while_nothing_comes_holds_one_waker() {
    let queue = Rc::new(Queue::default());
    let task = Arc::new(Task::default());
    let waker = Waker::from(task.clone());
    let mut cx = Context::from_waker(&waker);
    let mut gate = AcceptGate::default();
    for _ in 0..1000 {
        assert!(gate.poll(&mut cx, |cx| queue.poll_accept(cx)).is_pending());
    }
    assert_eq!(queue.parked.borrow().len(), 1, "one waker queued");
    assert_eq!(task.wakes(), 0);

    queue.arrive(7);
    assert_eq!(task.wakes(), 1, "the arrival wakes the task");
    assert_eq!(
        gate.poll(&mut cx, |cx| queue.poll_accept(cx)),
        Poll::Ready(7)
    );
    // After an accept the next poll goes through: more may be queued.
    queue.ready.borrow_mut().push(8);
    assert_eq!(
        gate.poll(&mut cx, |cx| queue.poll_accept(cx)),
        Poll::Ready(8)
    );
    for _ in 0..1000 {
        assert!(gate.poll(&mut cx, |cx| queue.poll_accept(cx)).is_pending());
    }
    assert_eq!(queue.parked.borrow().len(), 1, "one waker queued");
}

/// The arrival wakes the task that polled last, when another task took over
/// the accept.
#[test]
fn the_arrival_wakes_the_task_that_polled_last() {
    let queue = Queue::default();
    let (first, second) = (Arc::new(Task::default()), Arc::new(Task::default()));
    let mut gate = AcceptGate::default();
    let waker = Waker::from(first.clone());
    assert!(
        gate.poll(&mut Context::from_waker(&waker), |cx| queue.poll_accept(cx))
            .is_pending()
    );
    let waker = Waker::from(second.clone());
    assert!(
        gate.poll(&mut Context::from_waker(&waker), |cx| queue.poll_accept(cx))
            .is_pending()
    );
    queue.arrive(1);
    assert_eq!((first.wakes(), second.wakes()), (0, 1));
}

/// A wake that comes while the accept runs, before it returns pending,
/// makes the next poll go through.
#[test]
fn a_wake_during_the_poll_is_kept() {
    let task = Arc::new(Task::default());
    let waker = Waker::from(task.clone());
    let mut cx = Context::from_waker(&waker);
    let mut gate = AcceptGate::default();
    let polled = gate.poll(&mut cx, |cx| {
        cx.waker().wake_by_ref();
        Poll::<()>::Pending
    });
    assert!(polled.is_pending());
    assert_eq!(task.wakes(), 1);
    let mut polls = 0;
    let _ = gate.poll(&mut cx, |_| {
        polls += 1;
        Poll::<()>::Pending
    });
    assert_eq!(polls, 1, "woken, so polled again");
}

/// A wake that comes when no task waits (the task woke for it already) is
/// kept for the next poll.
#[test]
fn a_wake_with_no_task_waiting_is_kept() {
    let task = Arc::new(Task::default());
    let waker = Waker::from(task.clone());
    let mut cx = Context::from_waker(&waker);
    let mut gate = AcceptGate::default();
    let polled = gate.poll(&mut cx, |cx| {
        cx.waker().wake_by_ref();
        Poll::<()>::Pending
    });
    assert!(polled.is_pending());
    Waker::from(gate.waker.clone()).wake();
    assert_eq!(task.wakes(), 1, "the second wake finds no task");
    let mut polls = 0;
    let _ = gate.poll(&mut cx, |_| {
        polls += 1;
        Poll::<()>::Pending
    });
    assert_eq!(polls, 1, "woken, so polled again");
}

/// A QUIC connection over loopback: the server's end and the client's,
/// and the endpoints, which must outlive them.
async fn pair() -> (Connection, Connection, impl Sized) {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).expect("a certificate");
    let der = cert.der().clone();
    let key =
        rustls::pki_types::PrivateKeyDer::try_from(signing_key.serialize_der()).expect("the key");
    let mut server_tls =
        rustls::ServerConfig::builder_with_provider(crate::transport::tls::provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .expect("TLS 1.3")
            .with_no_client_auth()
            .with_single_cert(vec![der.clone()], key)
            .expect("the certificate");
    server_tls.alpn_protocols = vec![b"x".to_vec()];
    let mut roots = rustls::RootCertStore::empty();
    roots.add(der).expect("the root");
    let mut client_tls =
        rustls::ClientConfig::builder_with_provider(crate::transport::tls::provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .expect("TLS 1.3")
            .with_root_certificates(roots)
            .with_no_client_auth();
    client_tls.alpn_protocols = vec![b"x".to_vec()];
    let server = compio::quic::ServerBuilder::new_with_rustls_server_config(server_tls)
        .bind("127.0.0.1:0")
        .await
        .expect("the server binds");
    let addr = server.local_addr().expect("its address");
    let client = compio::quic::ClientBuilder::new_with_rustls_client_config(client_tls)
        .bind("127.0.0.1:0")
        .await
        .expect("the client binds");
    let accepted = rt::spawn({
        let server = server.clone();
        async move {
            let incoming = server.wait_incoming().await.expect("a connection");
            incoming.await.expect("its handshake")
        }
    });
    let to_server = client
        .connect(addr, "localhost", None)
        .expect("connects")
        .await
        .expect("the handshake");
    let to_client = accepted.await.expect("accepted");
    (to_client, to_server, (server, client))
}

/// h3's driver polls the accept of the peer's unidirectional streams each
/// time it wakes; the peer opens them only at the start. Gated, compio-quic
/// holds one waker, not one per poll (the soak's leak, #51), and a stream
/// the peer opens later still arrives.
#[test]
fn a_gated_connection_holds_one_waker_while_the_peer_opens_nothing() {
    rt::test(|| async {
        let (to_client, to_server, _endpoints) = pair().await;
        let mut gated = GatedConnection::new(to_server);
        let task = Arc::new(Task::default());
        let waker = Waker::from(task.clone());
        let mut cx = Context::from_waker(&waker);
        for _ in 0..1000 {
            let polled = quic::Connection::<Bytes>::poll_accept_recv(&mut gated, &mut cx);
            assert!(polled.is_pending());
            let polled = quic::Connection::<Bytes>::poll_accept_bidi(&mut gated, &mut cx);
            assert!(polled.is_pending());
        }
        assert!(held(&task) <= 2, "{} wakers held", held(&task));
        assert!(
            gated.recv.queued() <= 1 && gated.bidi.queued() <= 1,
            "one gate waker each"
        );

        let mut send = to_client.open_uni().expect("a stream");
        compio::io::AsyncWrite::write(&mut send, b"x".to_vec())
            .await
            .0
            .expect("written");
        std::future::poll_fn(|cx| {
            quic::Connection::<Bytes>::poll_accept_recv(&mut gated, cx).map(drop)
        })
        .await;

        // The rest goes to compio-quic as it is: opening and closing.
        let opened =
            std::future::poll_fn(|cx| quic::OpenStreams::<Bytes>::poll_open_bidi(&mut gated, cx))
                .await;
        assert!(opened.is_ok());
        quic::OpenStreams::<Bytes>::close(&mut gated, Code::H3_NO_ERROR, b"");
        let accepted =
            std::future::poll_fn(|cx| quic::Connection::<Bytes>::poll_accept_recv(&mut gated, cx))
                .await;
        assert!(accepted.is_err(), "closed");
    });
}

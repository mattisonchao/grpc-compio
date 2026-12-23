//! h2 wakes on a server that hands calls to other slots.

use std::sync::{Arc, Mutex};
use std::task::{Context, Wake, Waker};
use std::thread::ThreadId;
use std::time::Duration;

use h2::server::SendResponse;
use http::{Request, Response};

use super::*;
use crate::rt;
use crate::transport::in_process::{InProcessListener, connect};

/// Records the thread that woke it.
#[derive(Default)]
struct WokenOn(Mutex<Option<ThreadId>>);

impl Wake for WokenOn {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        *self.0.lock().expect("not poisoned") = Some(std::thread::current().id());
    }
}

/// A stream, answered with headers, ready to send.
fn sending(body: h2::RecvStream, respond: SendResponse<Chunk>) -> H2ServerStream {
    let mut stream = H2ServerStream::new(body, respond).shared_across_slots(true);
    stream
        .send_headers(Response::new(()), false)
        .expect("the stream is open");
    stream
}

// A call handed to another slot that is reset there gives its share of the
// connection's window back to streams that wait for it, and h2 wakes their
// tasks from that slot's thread. On a server that hands calls off, those
// wakes go through the wake gate: the waiting task is woken from its own
// thread, never through compio's bounded queue from the other.
#[test]
fn a_reset_on_another_slot_wakes_streams_waiting_for_window_from_their_own_thread() {
    rt::test(|| async {
        let listener = InProcessListener::new();
        let client_io = connect(listener.id()).expect("the listener is there");
        let server_io = listener.accept().await.expect("the client connects");
        let client = rt::spawn(async move {
            let (send, connection) = h2::client::handshake(client_io).await.expect("handshake");
            let driving = rt::spawn(async move {
                let _ = connection.await;
            });
            let mut send = send.ready().await.expect("ready");
            let request = || {
                Request::post("http://localhost/x")
                    .body(())
                    .expect("request")
            };
            // The client never reads the responses: the connection's window
            // stays as it is, 65,535 bytes.
            let (first, _) = send.send_request(request(), true).expect("first");
            let (second, _) = send.send_request(request(), true).expect("second");
            (driving, first, second)
        });
        let mut connection = h2::server::Builder::new()
            .handshake::<_, Chunk>(server_io)
            .await
            .expect("handshake");
        let (a, respond_a) = std::future::poll_fn(|cx| connection.poll_accept(cx))
            .await
            .expect("a call")
            .expect("a stream");
        let (b, respond_b) = std::future::poll_fn(|cx| connection.poll_accept(cx))
            .await
            .expect("a call")
            .expect("a stream");
        let driving = rt::spawn(async move {
            let _ = std::future::poll_fn(|cx| connection.poll_closed(cx)).await;
        });
        let _client = client.await.expect("the client ran");

        // The handed call takes the whole connection window.
        let mut handed = sending(a.into_body(), respond_a);
        let window = 65_535;
        let mut cx = Context::from_waker(Waker::noop());
        assert!(
            handed.poll_capacity(&mut cx, window).is_ready(),
            "the window is free"
        );
        // A call on this slot waits for window.
        let mut waiting = sending(b.into_body(), respond_b);
        let woken_on = Arc::new(WokenOn::default());
        let waker = Waker::from(woken_on.clone());
        assert!(
            waiting
                .poll_capacity(&mut Context::from_waker(&waker), 1)
                .is_pending(),
            "no window is left",
        );

        // The handed call is reset on its slot: h2 gives its window to the
        // waiting stream and wakes it, from there.
        std::thread::spawn(move || handed.reset(u32::from(h2::Reason::CANCEL)))
            .join()
            .expect("the other slot ran");
        for _ in 0..10_000 {
            if woken_on.0.lock().expect("not poisoned").is_some() {
                break;
            }
            rt::sleep(Duration::from_millis(1)).await;
        }
        let woken_on = *woken_on.0.lock().expect("not poisoned");
        assert_eq!(
            woken_on,
            Some(std::thread::current().id()),
            "woken from the other slot's thread, through compio's queue",
        );
        drop(waiting);
        drop(driving);
    });
}

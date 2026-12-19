//! A sender that outpaces its peer waits for HTTP/2 window instead of
//! queueing without bound, and what it queues takes memory in proportion
//! to the bytes queued, not to the number of messages. Runs on compio and
//! under the deterministic runtime.

// The allocator that counts live bytes implements `GlobalAlloc`.
#![allow(unsafe_code)]

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use common::script::{forever, open, send_body};
use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::Server;
use grpc_compio::{Request, Response, Status};

/// Counts the bytes allocated and not freed on each thread. The tests run
/// the server and the client on one thread.
struct Counting;

thread_local! {
    static LIVE: Cell<isize> = const { Cell::new(0) };
}

fn count(delta: isize) {
    let _ = LIVE.try_with(|live| live.set(live.get() + delta));
}

/// The bytes allocated and not freed on this thread.
fn live() -> isize {
    LIVE.with(Cell::get)
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            count(layout.size() as isize);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        count(-(layout.size() as isize));
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            count(new_size as isize - layout.size() as isize);
        }
        new
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

#[derive(Clone, PartialEq, prost::Message)]
struct Empty {}

type Codec = ProstCodec<Empty, Empty>;

/// Streams empty messages for as long as the client takes them, counting
/// those it has produced.
#[derive(Clone, Default)]
struct Flood {
    produced: Rc<Cell<usize>>,
}

impl NamedService for Flood {
    const NAME: &'static str = "test.Flood";
}

impl Service for Flood {
    async fn call(&self, call: Call) -> Status {
        if call.method() == "/test.Flood/Ignore" {
            // Takes no request message, ever.
            return Grpc::new(Codec::default())
                .client_streaming(call, |_req| async move {
                    forever().await;
                    Ok(Response::new(Empty {}))
                })
                .await;
        }
        let produced = self.produced.clone();
        // `Flood` never ends; `Thousand` ends after 1000 messages.
        let limit = match call.method() {
            "/test.Flood/Thousand" => 1000,
            _ => usize::MAX,
        };
        Grpc::new(Codec::default())
            .server_streaming(call, move |_req| async move {
                let messages = futures_util::stream::repeat_with(move || {
                    produced.set(produced.get() + 1);
                    Ok(Empty {})
                });
                Ok(Response::new(futures_util::StreamExt::take(
                    messages, limit,
                )))
            })
            .await
    }
}

/// The client's stream window: the most the server may send unread.
const WINDOW: usize = 256 * 1024;

/// What the sender queues itself before it waits, and some slack.
const QUEUED: usize = 64 * 1024;

#[test]
fn stalled_server_stream_blocks_the_handler_and_bounds_memory() {
    rt::test(|| async {
        let service = Flood::default();
        let produced = service.produced.clone();
        let server = start(service, Server::builder()).await;
        let io = rt::TcpStream::connect(server.addr).await.unwrap();
        let (h2, conn) = h2::client::Builder::new()
            .initial_window_size(WINDOW as u32)
            .initial_connection_window_size(16 * WINDOW as u32)
            .handshake(io)
            .await
            .unwrap();
        rt::spawn(async move {
            let _ = conn.await;
        })
        .detach();

        let before = live();
        let (response, mut tx) = open(&h2, request("/test.Flood/Flood", &[])).await;
        send_body(&mut tx, framed_msg(&Empty {}), true).await;
        // The client never reads the response body.
        let body = response.await.unwrap().into_body();
        rt::sleep(Duration::from_millis(200)).await;
        let first = produced.get();
        rt::sleep(Duration::from_millis(200)).await;
        let then = produced.get();
        let grown = live() - before;

        assert_eq!(first, then, "the handler waits for the window");
        // An empty message takes five bytes with its prefix.
        assert!(
            then * 5 <= WINDOW + QUEUED,
            "{then} messages produced for a window of {WINDOW} bytes"
        );
        // The window's worth of messages, on both sides of the connection,
        // takes memory in proportion to its bytes (it took 8 KiB a message).
        assert!(
            grown <= 4 * WINDOW as isize,
            "{grown} bytes held for {then} messages"
        );

        drop((body, tx));
        drop(h2);
        server.shutdown().await;
    });
}

#[test]
fn small_messages_share_data_frames() {
    rt::test(|| async {
        let server = start(Flood::default(), Server::builder()).await;
        let h2 = connect(server.addr).await;
        let (response, mut tx) = open(&h2, request("/test.Flood/Thousand", &[])).await;
        send_body(&mut tx, framed_msg(&Empty {}), true).await;
        let mut body = response.await.unwrap().into_body();
        let (mut frames, mut bytes) = (0, 0);
        while let Some(data) = body.data().await {
            let data = data.unwrap();
            let _ = body.flow_control().release_capacity(data.len());
            frames += 1;
            bytes += data.len();
        }
        assert_eq!(bytes, 1000 * 5);
        // The handler's stream is always ready, so its messages go out in
        // batches, not a frame each.
        assert!(frames <= 10, "1000 messages in {frames} DATA frames");
        drop(h2);
        server.shutdown().await;
    });
}

#[test]
fn stalled_client_stream_blocks_the_sender_and_bounds_memory() {
    rt::test(|| async {
        let server = start(
            Flood::default(),
            Server::builder()
                .initial_stream_window_size(WINDOW as u32)
                .initial_connection_window_size(16 * WINDOW as u32),
        )
        .await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let client = Client::new(endpoint.connect().await.unwrap());

        let before = live();
        let produced = Rc::new(Cell::new(0usize));
        let messages = {
            let produced = produced.clone();
            futures_util::stream::repeat_with(move || {
                produced.set(produced.get() + 1);
                Empty {}
            })
        };
        // The server never reads the request.
        let call = rt::spawn(async move {
            let _ = client
                .client_streaming(
                    Request::new(messages),
                    "/test.Flood/Ignore",
                    Codec::default(),
                )
                .await;
        });
        rt::sleep(Duration::from_millis(200)).await;
        let first = produced.get();
        rt::sleep(Duration::from_millis(200)).await;
        let then = produced.get();
        let grown = live() - before;

        assert_eq!(first, then, "the sender waits for the window");
        assert!(
            then * 5 <= WINDOW + QUEUED,
            "{then} messages produced for a window of {WINDOW} bytes"
        );
        assert!(
            grown <= 4 * WINDOW as isize,
            "{grown} bytes held for {then} messages"
        );

        // Cancels the call.
        drop(call);
        server.shutdown().await;
    });
}

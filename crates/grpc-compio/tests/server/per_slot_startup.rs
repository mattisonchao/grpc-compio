//! `PerSlot` start-up edge cases (#223): errors found after the bind fail
//! the start, a closure that panics fails it at once, a config error isn't
//! held up by a stuck slot, and a slot's servers can't run on two threads.

use std::net::SocketAddr;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use grpc_compio::routing::Slot;
use grpc_compio::server::{Call, Listener, ListenerOptions, Server, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Status, rt};

/// Answers every call with OK.
struct Okay;

impl Service for Okay {
    async fn call(&self, _call: Call) -> Status {
        Status::ok("")
    }
}

fn any() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// Every server of a slot runs on one thread, which drains the slot's
/// inbox: a server for the same slot on another thread is refused.
#[test]
fn a_slots_servers_on_two_threads_fail_with_config_error() {
    let slot = Slot::group(1).next().unwrap();
    let first = slot.clone();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (bound, ready) = mpsc::channel();
    let stopping = stop.clone();
    let thread = std::thread::spawn(move || {
        rt::block_on(async move {
            let listener = Listener::bind(any(), ListenerOptions::new()).await.unwrap();
            let serving = Server::builder()
                .slot(&first)
                .fallback(Okay)
                .serve_with_listener(listener, async move {
                    while !stopping.load(std::sync::atomic::Ordering::Acquire) {
                        rt::sleep(Duration::from_millis(5)).await;
                    }
                });
            let mut serving = std::pin::pin!(serving);
            // Claim the slot, then tell the test.
            let _ = std::future::poll_fn(|cx| {
                let _ = serving.as_mut().poll(cx);
                std::task::Poll::Ready(())
            })
            .await;
            bound.send(()).unwrap();
            serving.await.unwrap();
        });
    });
    ready.recv().unwrap();
    let second = rt::block_on(async {
        let listener = Listener::bind(any(), ListenerOptions::new()).await.unwrap();
        Server::builder()
            .slot(&slot)
            .fallback(Okay)
            .serve_with_listener(listener, std::future::ready(()))
            .await
    });
    match second {
        Err(Error::Config(message)) => assert!(message.contains("thread"), "{message}"),
        other => panic!("expected Error::Config, got {other:?}"),
    }
    stop.store(true, std::sync::atomic::Ordering::Release);
    thread.join().unwrap();
}

//! Once a series' handles exist, recording a call allocates nothing: the
//! observer's own work, on both sides, is counted with an allocator that
//! counts only while an observer hook runs. A process of its own, for its
//! global allocator. Runs on compio and on compio-sim.

// A counting global allocator needs `unsafe impl GlobalAlloc`; it only
// forwards to the system allocator.
#![allow(unsafe_code)]

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::time::Duration;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client, RetryStats};
use grpc_compio::server::Server;
use grpc_compio::service::{CallInfo, CallObserver, CallSpan, OverloadEvent};
use grpc_compio::{GrpcMethod, Request, Status, rt};
use grpc_compio_otel::{OtelObserver, OtelSpan};

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
}

/// The system allocator, counting the calling thread's allocations while
/// `COUNTING` is set.
struct Counting;

// SAFETY: forwards every call to the system allocator unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count();
        // SAFETY: the caller upholds `alloc`'s contract.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller upholds `dealloc`'s contract.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count();
        // SAFETY: the caller upholds `realloc`'s contract.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn count() {
    let _ = COUNTING.try_with(|counting| {
        if counting.get() {
            let _ = ALLOCATIONS.try_with(|n| n.set(n.get() + 1));
        }
    });
}

/// Runs `f`, counting its allocations.
fn counted<T>(f: impl FnOnce() -> T) -> T {
    COUNTING.with(|c| c.set(true));
    let out = f();
    COUNTING.with(|c| c.set(false));
    out
}

/// An `OtelObserver` whose hooks are counted.
struct Watched(OtelObserver);

struct WatchedSpan(OtelSpan);

impl CallObserver for Watched {
    type Span = WatchedSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> WatchedSpan {
        WatchedSpan(counted(|| self.0.on_start(call)))
    }

    fn on_overload(&self, event: OverloadEvent) {
        counted(|| self.0.on_overload(event));
    }
}

impl CallSpan for WatchedSpan {
    fn on_message_received_bytes(&self, size: usize) {
        counted(|| self.0.on_message_received_bytes(size));
    }

    fn on_message_sent_bytes(&self, size: usize) {
        counted(|| self.0.on_message_sent_bytes(size));
    }

    fn on_optional_label(&self, key: &str, value: &str) {
        counted(|| self.0.on_optional_label(key, value));
    }

    fn on_attempt_end(&self, status: &Status) {
        counted(|| self.0.on_attempt_end(status));
    }

    fn on_retry_stats(&self, stats: RetryStats) {
        counted(|| self.0.on_retry_stats(stats));
    }

    fn on_end(self, status: &Status, elapsed: Duration) {
        counted(|| self.0.on_end(status, elapsed));
    }
}

#[test]
fn a_warm_call_allocates_nothing_in_the_observers() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server =
            start(Server::builder().observer(Watched(OtelObserver::new(metrics.provider())))).await;
        let client = OtelObserver::client(metrics.provider(), "alloc")
            .enable_metrics(["grpc.client.call.retry_delay"])
            .optional_labels(["grpc.client.call.custom"]);
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy()
            .observer(Watched(client));
        let client = Client::new(channel);
        let call = || {
            let mut request = Request::new(num(7));
            request
                .extensions_mut()
                .insert(GrpcMethod::new("test.Svc", "Echo"));
            client.unary(request, "/test.Svc/Echo", Codec::default())
        };
        // Warm: every series this call records now has its handles.
        for _ in 0..3 {
            call().await.unwrap();
        }
        ALLOCATIONS.with(|n| n.set(0));
        for _ in 0..100 {
            call().await.unwrap();
        }
        // The server's last span may end just after the response arrives.
        rt::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            metrics.counter(
                "grpc.server.call.started",
                &[("grpc.method", "test.Svc/Echo")]
            ),
            103
        );
        assert_eq!(ALLOCATIONS.with(Cell::get), 0);
        server.shutdown().await;
    });
}

//! gRPC C++'s slot end-to-end scenarios for server shutdown, with a raw h2
//! client. Each test names the C++ file it comes from, under
//! grpc/test/core/end2end/tests. Runs on compio and under the deterministic
//! runtime.

use crate::common;

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use common::script::*;
use common::*;
use grpc_compio::rt;
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Status};

/// Waits for `go`, then ends the call with UNIMPLEMENTED "xyz".
fn answers_on(seen: &Seen, go: &Trigger) -> Script {
    let seen = seen.clone();
    let go = go.clone();
    script(move |call| {
        let guard = seen.start(&call);
        let go = go.clone();
        async move {
            go.wait().await;
            guard.finish(Status::unimplemented("xyz"))
        }
    })
}

/// Shuts `server` down on its own task, and says when that is done.
fn shut_down(server: Running) -> (Rc<Cell<bool>>, rt::JoinHandle<()>) {
    let done = Rc::new(Cell::new(false));
    let task = rt::spawn({
        let done = done.clone();
        async move {
            server.shutdown().await;
            done.set(true);
        }
    });
    (done, task)
}

// graceful_server_shutdown.cc: the server shuts down while a call is in
// flight; the call still finishes normally, and only then is the server
// done.
#[test]
fn cpp_graceful_server_shutdown() {
    rt::test(|| async {
        let seen = Seen::default();
        let go = Trigger::default();
        let server = start(answers_on(&seen, &go), Server::builder()).await;
        let h2 = connect(server.addr).await;
        let (response, mut tx) = open(&h2, request(&path("foo"), &[("grpc-timeout", "10S")])).await;
        tx.send_data(Bytes::new(), true).unwrap();
        while seen.calls.get() == 0 {
            rt::sleep(Duration::from_millis(1)).await;
        }
        let (done, task) = shut_down(server);
        rt::sleep(Duration::from_millis(100)).await;
        assert!(!done.get(), "the server waits for the call in flight");
        go.fire();
        let a = read_answer(response).await;
        assert_eq!(a.code(), Code::Unimplemented);
        assert_eq!(a.status().message(), "xyz");
        assert_eq!(*seen.method.borrow(), path("foo"));
        assert_eq!(seen.ended().await, End::Finished, "not cancelled");
        drop(h2);
        task.await.unwrap();
        assert!(done.get());
    });
}

/// disappearing_server.cc: OneRequestAndShutdownServer, against a server on
/// `listener`.
async fn one_request_and_shutdown_server(listener: Listener) {
    let seen = Seen::default();
    let go = Trigger::default();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let mut builder = Server::builder();
    let router = builder.add_service(answers_on(&seen, &go));
    let serving = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    let server = Running {
        addr,
        stop,
        serving,
    };
    let h2 = connect(addr).await;
    let (response, mut tx) = open(&h2, request(&path("method"), &[("grpc-timeout", "30S")])).await;
    tx.send_data(Bytes::new(), true).unwrap();
    while seen.calls.get() == 0 {
        rt::sleep(Duration::from_millis(1)).await;
    }
    let (_, task) = shut_down(server);
    go.fire();
    let a = read_answer(response).await;
    assert_eq!(a.code(), Code::Unimplemented);
    assert_eq!(a.status().message(), "xyz");
    assert_eq!(*seen.method.borrow(), path("method"));
    assert_eq!(seen.ended().await, End::Finished, "not cancelled");
    drop(h2);
    task.await.unwrap();
}

// disappearing_server.cc: DisappearingServer. A call against a server that
// then shuts down, and another against a new server on the same address.
#[test]
fn cpp_disappearing_server() {
    rt::test(|| async {
        // The first server keeps the port it was given; the second binds
        // the same one right after the first has gone.
        let first = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = first.local_addr().unwrap();
        one_request_and_shutdown_server(first).await;
        let second = common::rebind(addr).await;
        one_request_and_shutdown_server(second).await;
    });
}

//! The runtime seam's edges: join handles after their task ended, tasks
//! that panic or are cancelled, and sockets with default options.

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::task::{Context, Waker};

#[cfg(not(compio_sim))]
use grpc_compio::rt::JoinError;
use grpc_compio::rt::{self, SocketOptions, TcpListener, TcpStream};

/// A handle awaited to the end can still be detached: there is nothing left to let run.
#[test]
fn detaching_a_finished_handle_is_a_no_op() {
    rt::test(|| async {
        let mut handle = rt::spawn(async { 1 });
        assert_eq!((&mut handle).await.unwrap(), 1);
        handle.detach();
    });
}

/// Polling a handle again after it gave its output is a bug, and panics saying so.
#[test]
fn polling_a_finished_handle_panics() {
    rt::test(|| async {
        let mut handle = rt::spawn(async { 1 });
        assert_eq!((&mut handle).await.unwrap(), 1);
        let mut cx = Context::from_waker(Waker::noop());
        let panic = catch_unwind(AssertUnwindSafe(|| {
            let _ = Pin::new(&mut handle).poll(&mut cx);
        }))
        .unwrap_err();
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"JoinHandle polled after it completed")
        );
    });
}

/// A task that panics reports it through its handle.
#[cfg(not(compio_sim))]
#[test]
fn a_panicking_task_reports_panicked() {
    rt::test(|| async {
        let handle = rt::spawn(async { panic!("the task fails") });
        assert!(matches!(handle.await, Err(JoinError::Panicked)));
    });
}

/// A task whose runtime ended before it finished reports that it was cancelled.
#[cfg(not(compio_sim))]
#[test]
fn a_task_outlived_by_its_handle_is_cancelled() {
    // In an `Option`: the handle is the result, not something to await here.
    let handle = rt::block_on(async { Some(rt::spawn(std::future::pending::<()>())) }).unwrap();
    let result = rt::block_on(handle);
    assert!(matches!(result, Err(JoinError::Cancelled)), "{result:?}");
}

/// Default socket options set no buffer sizes, and still connect.
#[test]
fn default_socket_options_connect() {
    rt::test(|| async {
        let options = SocketOptions::default();
        let listener =
            TcpListener::bind_with_socket_options("127.0.0.1:0".parse().unwrap(), options)
                .await
                .unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = rt::spawn(async move { listener.accept().await.map(|(s, _)| s.peer_addr()) });
        let stream = TcpStream::connect_with_socket_options(addr, options)
            .await
            .unwrap();
        assert_eq!(accept.await.unwrap().unwrap(), stream.local_addr());
    });
}

/// Socket options apply to IPv6 sockets too.
#[cfg(not(compio_sim))]
#[test]
fn socket_options_on_ipv6() {
    rt::test(|| async {
        let options = SocketOptions {
            send_buffer: Some(4096),
            recv_buffer: Some(4096),
        };
        let listener = TcpListener::bind_with_socket_options("[::1]:0".parse().unwrap(), options)
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = rt::spawn(async move { listener.accept().await.map(|(s, _)| s.peer_addr()) });
        let stream = TcpStream::connect_with_socket_options(addr, options)
            .await
            .unwrap();
        assert_eq!(accept.await.unwrap().unwrap(), stream.local_addr());
    });
}

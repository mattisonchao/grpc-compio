//! Shielded services over HTTP/1.1 (`accept_http1`, through the
//! pass-through adapter of `http1_serving`), with a raw TCP client: for
//! every kind of call, a handler runs on after its connection broke or its
//! deadline passed (HTTP/1.1 has no reset of its own), and the client sees
//! what it sees without the shield. A shutdown waits for such a handler,
//! and cancels it once its grace has passed. Without the shield, the
//! handler is dropped. On compio.

use crate::common;
use crate::http1_serving::server;
use crate::shielded::{After, Fault, Kind, SHORT, handler, now};

use std::net::SocketAddr;
use std::time::Duration;

use common::script::*;
use common::*;
use grpc_compio::{Code, rt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Reads from `tcp` until what came holds `needle`, for at most 10 s.
async fn read_until(tcp: &mut rt::TcpStream, needle: &str) -> String {
    let mut seen = Vec::new();
    let mut buf = [0u8; 4096];
    let reading = async {
        while !String::from_utf8_lossy(&seen).contains(needle) {
            let n = tcp.read(&mut buf).await.unwrap();
            assert!(
                n > 0,
                "closed before {needle:?}: {}",
                String::from_utf8_lossy(&seen)
            );
            seen.extend_from_slice(&buf[..n]);
        }
    };
    rt::timeout(Duration::from_secs(10), reading)
        .await
        .expect("the answer came");
    String::from_utf8_lossy(&seen).into_owned()
}

/// Starts a call of `kind` on a new connection, with a deadline of
/// [`SHORT`] for [`Fault::Deadline`] (and 30 s otherwise), and its first
/// exchange; then `fault` makes the caller go. Returns the connection,
/// unless it broke.
async fn call_and_go(
    addr: SocketAddr,
    seen: &Seen,
    kind: Kind,
    fault: Fault,
) -> Option<rt::TcpStream> {
    let read = seen.messages.borrow().len() + 1;
    let timeout = if fault == Fault::Deadline {
        SHORT
    } else {
        "30S"
    };
    let mut tcp = rt::TcpStream::connect(addr).await.unwrap();
    let body = framed(b"first");
    let mut request = format!(
        "POST /e2e.Slot/x HTTP/1.1\r\nhost: test\r\ncontent-type: application/grpc-web+test\r\n\
         grpc-timeout: {timeout}\r\ntransfer-encoding: chunked\r\n\r\n{:x}\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(&body);
    request.extend_from_slice(b"\r\n");
    if !kind.streams_requests() {
        request.extend_from_slice(b"0\r\n\r\n");
    }
    tcp.write_all(&request).await.unwrap();
    tcp.flush().await.unwrap();
    seen.read(read).await;
    if kind.streams_responses() {
        read_until(&mut tcp, "first").await;
    }
    match fault {
        Fault::Reset => unreachable!("HTTP/1.1 has no reset"),
        Fault::Broken => None,
        Fault::Deadline => {
            let answer = read_until(&mut tcp, "grpc-message").await;
            // In the head (Trailers-Only), or in the adapter's trailer frame.
            let code = Code::DeadlineExceeded as i32;
            let status = format!("grpc-status:{code}");
            assert!(
                answer.replace(": ", ":").contains(&status),
                "{kind:?}: {answer}"
            );
            Some(tcp)
        }
    }
}

#[test]
fn a_shielded_handler_runs_on_over_http1() {
    rt::test(|| async {
        for fault in [Fault::Broken, Fault::Deadline] {
            for kind in Kind::ALL {
                let (seen, after) = (Seen::default(), After::default());
                let service = handler(&seen, kind, &now(), &after).shielded();
                let running = start(service, server()).await;
                let held = call_and_go(running.addr, &seen, kind, fault).await;
                assert_eq!(seen.ended().await, End::Finished, "{kind:?} {fault:?}");
                assert_eq!(
                    after.get(),
                    Some((true, Code::Cancelled, Code::Cancelled)),
                    "{kind:?} {fault:?}"
                );
                drop(held);
                running.shutdown().await;
            }
        }
    });
}

#[test]
fn an_unshielded_handler_is_dropped_over_http1() {
    rt::test(|| async {
        for fault in [Fault::Broken, Fault::Deadline] {
            for kind in Kind::ALL {
                let (seen, after) = (Seen::default(), After::default());
                let service = handler(&seen, kind, &now(), &after);
                let running = start(service, server()).await;
                let held = call_and_go(running.addr, &seen, kind, fault).await;
                assert_eq!(seen.ended().await, End::Cancelled, "{kind:?} {fault:?}");
                assert_eq!(after.get(), None);
                drop(held);
                running.shutdown().await;
            }
        }
    });
}

/// The shutdown waits for a shielded handler whose connection broke, and
/// with a grace, cancels it once the grace has passed.
#[test]
fn a_shutdown_waits_for_a_shielded_handler_over_http1_until_its_grace() {
    rt::test(|| async {
        let (seen, after, go) = (Seen::default(), After::default(), Trigger::default());
        let service = handler(&seen, Kind::Bidi, &go, &after).shielded();
        let running = start(service, server()).await;
        call_and_go(running.addr, &seen, Kind::Bidi, Fault::Broken).await;
        let Running { stop, serving, .. } = running;
        stop.fire();
        let mut serving = std::pin::pin!(serving);
        let early = rt::timeout(Duration::from_millis(300), serving.as_mut()).await;
        assert!(
            early.is_err(),
            "the server returned under a running handler"
        );
        go.fire();
        rt::timeout(Duration::from_secs(10), serving)
            .await
            .expect("the server returns once the handler ended")
            .unwrap()
            .unwrap();
        assert_eq!(seen.end.get(), End::Finished);

        let grace = Duration::from_millis(200);
        let (seen, after, never) = (Seen::default(), After::default(), Trigger::default());
        let service = handler(&seen, Kind::Unary, &never, &after).shielded();
        let running = start(service, server().shutdown_grace(grace)).await;
        call_and_go(running.addr, &seen, Kind::Unary, Fault::Broken).await;
        let started = rt::now();
        rt::timeout(Duration::from_secs(10), running.shutdown())
            .await
            .expect("the server returns after the grace");
        assert!(started.elapsed() >= grace, "{:?}", started.elapsed());
        assert_eq!(seen.end.get(), End::Cancelled);
        assert_eq!(after.get(), None);
    });
}

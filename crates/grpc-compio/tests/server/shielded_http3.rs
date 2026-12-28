//! Shielded services over HTTP/3, with grpc-compio's client: for every kind
//! of call, a handler runs on after its client reset the call, its
//! connection closed, or its deadline passed, and the client sees what it
//! sees without the shield. A shutdown waits for such a handler, and
//! cancels it once its grace has passed. Without the shield, the handler
//! is dropped. On compio.

use crate::certs;
use crate::common;
use crate::shielded::{After, Fault, Kind, handler, now};

use std::time::Duration;

use bytes::Bytes;
use common::script::*;
use common::*;
use futures_util::stream::{self, StreamExt};
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::Server;
use grpc_compio::transport::ClientTlsConfig;
use grpc_compio::{Code, Request, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(bytes = "bytes", tag = "1")]
    data: Bytes,
}

type Codec = ProstCodec<Msg, Msg>;

/// A server of `service` on HTTP/3 alone, and the TLS its clients need.
fn start_h3(service: Script, server: Server) -> (Running, ClientTlsConfig) {
    let pki = certs::Pki::new();
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let stop = Trigger::default();
    let mut server = server
        .tls_config(pki.server())
        .unwrap()
        .http3_socket(socket);
    let serving = rt::spawn(
        server
            .add_service(service)
            .serve_with_shutdown(stop.clone().wait()),
    );
    let running = Running {
        addr,
        stop,
        serving,
    };
    (running, pki.client())
}

fn channel(running: &Running, tls: &ClientTlsConfig) -> Channel {
    Endpoint::from_shared(format!("https://{}", running.addr))
        .unwrap()
        .http3(true)
        .tls_config(tls.clone())
        .unwrap()
        .connect_lazy()
}

/// `message` with the deadline `timeout` from now.
fn timed<T>(message: T, timeout: Duration) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(timeout);
    request
}

/// The code of a call's end.
fn code<T>(result: Result<T, Status>) -> Code {
    result.err().map_or(Code::Ok, |status| status.code())
}

/// The code a call of `kind` ends with, on its client: its one response,
/// or for a kind that streams them, the end of the stream after the first.
async fn one_call(channel: Channel, kind: Kind, timeout: Duration) -> Code {
    let client = Client::new(channel);
    let first = || Msg {
        data: Bytes::from_static(b"first"),
    };
    // A request stream that sends its first message, then stays open.
    let open = || stream::iter([first()]).chain(stream::pending());
    let path = path("x");
    let mut responses = match kind {
        Kind::Unary => {
            let call = client.unary(timed(first(), timeout), &path, Codec::default());
            return code(call.await);
        }
        Kind::ClientStreaming => {
            let call = client.client_streaming(timed(open(), timeout), &path, Codec::default());
            return code(call.await);
        }
        Kind::ServerStreaming => {
            let call = client.server_streaming(timed(first(), timeout), &path, Codec::default());
            match call.await {
                Ok(response) => response.into_inner(),
                Err(status) => return status.code(),
            }
        }
        Kind::Bidi => {
            let call = client.streaming(timed(open(), timeout), &path, Codec::default());
            match call.await {
                Ok(response) => response.into_inner(),
                Err(status) => return status.code(),
            }
        }
    };
    loop {
        match responses.message().await {
            Ok(Some(_)) => {}
            Ok(None) => return Code::Ok,
            Err(status) => return status.code(),
        }
    }
}

/// Starts a call of `kind` on its own task, waits for the handler to have
/// read its first message, then has `fault` make the caller go; the
/// client's view of the call's end is checked against what it is without
/// a shield.
async fn call_and_go(
    running: &Running,
    tls: &ClientTlsConfig,
    seen: &Seen,
    kind: Kind,
    fault: Fault,
) {
    let read = seen.messages.borrow().len() + 1;
    let timeout = if fault == Fault::Deadline {
        Duration::from_millis(300)
    } else {
        Duration::from_secs(30)
    };
    let channel = channel(running, tls);
    let call = rt::spawn(one_call(channel.clone(), kind, timeout));
    seen.read(read).await;
    match fault {
        // Dropping the call resets its stream.
        Fault::Reset => drop(call),
        Fault::Broken => {
            channel.close();
            let ended = rt::timeout(Duration::from_secs(10), call).await;
            assert_eq!(ended.expect("the call ends").unwrap(), Code::Cancelled);
        }
        Fault::Deadline => {
            let ended = rt::timeout(Duration::from_secs(10), call).await;
            assert_eq!(
                ended.expect("the call ends").unwrap(),
                Code::DeadlineExceeded
            );
        }
    }
}

const FAULTS: [Fault; 3] = [Fault::Reset, Fault::Broken, Fault::Deadline];

#[test]
fn a_shielded_handler_runs_on_over_http3() {
    rt::test(|| async {
        for fault in FAULTS {
            for kind in Kind::ALL {
                let (seen, after) = (Seen::default(), After::default());
                let service = handler(&seen, kind, &now(), &after).shielded();
                let (running, tls) = start_h3(service, Server::builder());
                call_and_go(&running, &tls, &seen, kind, fault).await;
                assert_eq!(seen.ended().await, End::Finished, "{kind:?} {fault:?}");
                assert_eq!(
                    after.get(),
                    Some((true, Code::Cancelled, Code::Cancelled)),
                    "{kind:?} {fault:?}"
                );
                running.shutdown().await;
            }
        }
    });
}

#[test]
fn an_unshielded_handler_is_dropped_over_http3() {
    rt::test(|| async {
        for fault in FAULTS {
            for kind in Kind::ALL {
                let (seen, after) = (Seen::default(), After::default());
                let service = handler(&seen, kind, &now(), &after);
                let (running, tls) = start_h3(service, Server::builder());
                call_and_go(&running, &tls, &seen, kind, fault).await;
                assert_eq!(seen.ended().await, End::Cancelled, "{kind:?} {fault:?}");
                assert_eq!(after.get(), None);
                running.shutdown().await;
            }
        }
    });
}

/// The shutdown waits for a shielded handler whose connection closed, and
/// with a grace, cancels it once the grace has passed.
#[test]
fn a_shutdown_waits_for_a_shielded_handler_over_http3_until_its_grace() {
    rt::test(|| async {
        let (seen, after, go) = (Seen::default(), After::default(), Trigger::default());
        let service = handler(&seen, Kind::Bidi, &go, &after).shielded();
        let (running, tls) = start_h3(service, Server::builder());
        call_and_go(&running, &tls, &seen, Kind::Bidi, Fault::Broken).await;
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
        let (running, tls) = start_h3(service, Server::builder().shutdown_grace(grace));
        call_and_go(&running, &tls, &seen, Kind::Unary, Fault::Reset).await;
        let started = rt::now();
        rt::timeout(Duration::from_secs(10), running.shutdown())
            .await
            .expect("the server returns after the grace");
        assert!(started.elapsed() >= grace, "{:?}", started.elapsed());
        assert_eq!(seen.end.get(), End::Cancelled);
        assert_eq!(after.get(), None);
    });
}

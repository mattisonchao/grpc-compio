//! `CallSpan::on_remote_addr`: a client observer hears the server of each
//! attempt when its stream opens, before its response headers; again for
//! a retry; and not at all on a connection without an IP address. Runs on
//! compio and on compio-sim.

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::server::{Call, Listener, Server};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Code, Request, Status, rt};

use crate::common::script::{path, script};
use crate::common::{Running, Trigger, start};

#[derive(Debug, Clone, PartialEq)]
enum Event {
    RemoteAddr(SocketAddr),
    Headers,
    AttemptEnd(Code),
    End(Code),
}

#[derive(Clone, Default)]
struct Log(Rc<RefCell<Vec<Event>>>);

impl Log {
    fn take(&self) -> Vec<Event> {
        std::mem::take(&mut *self.0.borrow_mut())
    }
}

impl CallObserver for Log {
    type Span = Log;

    fn on_start(&self, call: &CallInfo<'_>) -> Log {
        assert_eq!(call.remote_addr(), None);
        self.clone()
    }
}

impl CallSpan for Log {
    fn on_remote_addr(&self, addr: SocketAddr) {
        self.0.borrow_mut().push(Event::RemoteAddr(addr));
    }

    fn on_response_headers(&self, _: &MetadataMap) {
        self.0.borrow_mut().push(Event::Headers);
    }

    fn on_attempt_end(&self, status: &Status) {
        self.0.borrow_mut().push(Event::AttemptEnd(status.code()));
    }

    fn on_end(self, status: &Status, _: Duration) {
        self.0.borrow_mut().push(Event::End(status.code()));
    }
}

/// A server whose first `fail_first` calls fail `UNAVAILABLE`
/// (Trailers-Only); the others answer with headers and an empty message.
fn service(fail_first: usize) -> crate::common::script::Script {
    let calls = Rc::new(Cell::new(0));
    script(move |mut call: Call| {
        let n = calls.get();
        calls.set(n + 1);
        async move {
            if n < fail_first {
                return Status::unavailable("try again");
            }
            call.responses.send_headers();
            let _ = call.responses.send_message(Bytes::new()).await;
            Status::ok("")
        }
    })
}

/// A unary call with an empty message, to its end.
async fn unary(channel: &Channel) -> Code {
    let stream = match channel.call(&path("Call"), Request::new(()), 1024).await {
        Ok(stream) => stream,
        Err(status) => return status.code(),
    };
    let _ = stream.send_message(Bytes::new()).await;
    stream.close_send();
    loop {
        match stream.message().await {
            Ok(Some(_)) => {}
            Ok(None) => return Code::Ok,
            Err(status) => return status.code(),
        }
    }
}

#[test]
fn each_call_hears_its_server_before_the_headers() {
    rt::test(|| async {
        let server = start(service(0), Server::builder()).await;
        let log = Log::default();
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy()
            .observer(log.clone());
        assert_eq!(unary(&channel).await, Code::Ok);
        assert_eq!(
            log.take(),
            [
                Event::RemoteAddr(server.addr),
                Event::Headers,
                Event::End(Code::Ok)
            ]
        );
        server.shutdown().await;
    });
}

#[test]
fn a_retry_hears_its_server_again() {
    rt::test(|| async {
        let server: Running = start(service(1), Server::builder()).await;
        let config = r#"{"methodConfig": [{"name": [{"service": "e2e.Core"}],
            "retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.05s",
            "maxBackoff": "0.2s", "backoffMultiplier": 2,
            "retryableStatusCodes": ["UNAVAILABLE"]}}]}"#
            .parse::<ServiceConfig>()
            .unwrap();
        let log = Log::default();
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .service_config(config)
            .connect_lazy()
            .observer(log.clone());
        assert_eq!(unary(&channel).await, Code::Ok);
        assert_eq!(
            log.take(),
            [
                Event::RemoteAddr(server.addr),
                Event::AttemptEnd(Code::Unavailable),
                Event::RemoteAddr(server.addr),
                Event::Headers,
                Event::End(Code::Ok)
            ]
        );
        server.shutdown().await;
    });
}

#[test]
fn a_connection_without_an_address_tells_nothing() {
    rt::test(|| async {
        let (listener, endpoint) = Listener::in_process();
        let stop = Trigger::default();
        let serving = rt::spawn(
            Server::builder()
                .add_service(service(0))
                .serve_with_listener(listener, stop.clone().wait()),
        );
        let log = Log::default();
        let channel = endpoint.connect_lazy().observer(log.clone());
        assert_eq!(unary(&channel).await, Code::Ok);
        assert_eq!(log.take(), [Event::Headers, Event::End(Code::Ok)]);
        channel.close();
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

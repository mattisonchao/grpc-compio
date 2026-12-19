//! The server observer's per-event hooks: request and response message
//! bytes, the end of the request, the response headers and cancellation,
//! in the order they happen. Runs on compio and under the deterministic
//! runtime.

use crate::common;

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::transport::Server;
use grpc_compio::{Code, Request, Response, Status, rt};
use prost::Message;

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

fn num(value: i64) -> Num {
    Num { value }
}

type Codec = ProstCodec<Num, Num>;

struct Svc {
    #[cfg(feature = "gzip")]
    gzip: bool,
}

impl Svc {
    fn plain() -> Self {
        Svc {
            #[cfg(feature = "gzip")]
            gzip: false,
        }
    }

    fn grpc(&self) -> Grpc<Codec> {
        let grpc = Grpc::new(Codec::default());
        #[cfg(feature = "gzip")]
        if self.gzip {
            use grpc_compio::codec::CompressionEncoding::Gzip;
            return grpc.accept_compressed(Gzip).send_compressed(Gzip);
        }
        grpc
    }
}

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = self.grpc();
        match call.method() {
            "/test.Svc/Echo" => {
                grpc.unary(call, |req| async move {
                    let mut response = Response::new(req.into_inner());
                    response
                        .metadata_mut()
                        .insert("x-head", MetadataValue::from_static("h"));
                    Ok(response)
                })
                .await
            }
            "/test.Svc/Sleep" => {
                grpc.unary(call, |_req| async move {
                    rt::sleep(Duration::from_secs(3600)).await;
                    Ok(Response::new(num(0)))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Event {
    Start {
        authority: Option<String>,
        deadline: bool,
    },
    Request(Vec<u8>),
    Received,
    RequestEnd,
    Headers(Option<String>),
    Response(Vec<u8>),
    Sent,
    Cancel,
    End(Code),
}

#[derive(Clone, Default)]
struct Recorder(Rc<RefCell<Vec<Event>>>);

impl Recorder {
    fn push(&self, event: Event) {
        self.0.borrow_mut().push(event);
    }

    async fn ended(&self) -> Vec<Event> {
        for _ in 0..500 {
            if matches!(self.0.borrow().last(), Some(Event::End(_))) {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        self.0.borrow().clone()
    }
}

impl CallObserver for Recorder {
    type Span = Recorder;

    fn on_start(&self, call: &CallInfo<'_>) -> Recorder {
        self.push(Event::Start {
            authority: call.authority().map(str::to_owned),
            deadline: call.deadline().is_some(),
        });
        self.clone()
    }
}

impl CallSpan for Recorder {
    fn on_message_received(&self) {
        self.push(Event::Received);
    }

    fn on_message_sent(&self) {
        self.push(Event::Sent);
    }

    fn on_request_message(&self, message: &[u8]) {
        self.push(Event::Request(message.to_vec()));
    }

    fn on_request_end(&self) {
        self.push(Event::RequestEnd);
    }

    fn on_response_headers(&self, metadata: &MetadataMap) {
        let head = metadata
            .get("x-head")
            .map(|v| v.to_str().unwrap().to_owned());
        self.push(Event::Headers(head));
    }

    fn on_response_message(&self, message: &[u8]) {
        self.push(Event::Response(message.to_vec()));
    }

    fn on_cancel(&self) {
        self.push(Event::Cancel);
    }

    fn on_end(self, status: &Status, _elapsed: Duration) {
        self.push(Event::End(status.code()));
    }
}

async fn unary_events(
    svc: Svc,
    client: impl FnOnce(Client<grpc_compio::client::Channel>) -> Client<grpc_compio::client::Channel>,
) {
    let rec = Recorder::default();
    let server = start(svc, Server::builder().observer(rec.clone())).await;
    let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
    let c = client(Client::new(endpoint.connect_lazy()));
    let mut req = Request::new(num(7));
    req.set_timeout(Duration::from_secs(30));
    c.unary(req, "/test.Svc/Echo", Codec::default())
        .await
        .unwrap();
    let bytes = num(7).encode_to_vec();
    assert_eq!(
        rec.ended().await,
        [
            Event::Start {
                authority: Some(server.addr.to_string()),
                deadline: true,
            },
            Event::Request(bytes.clone()),
            Event::Received,
            Event::RequestEnd,
            Event::Headers(Some("h".into())),
            Event::Response(bytes),
            Event::Sent,
            Event::End(Code::Ok),
        ]
    );
    c.inner().close();
    server.shutdown().await;
}

#[test]
fn unary_events_in_order() {
    rt::test(|| unary_events(Svc::plain(), |c| c));
}

/// Compressed both ways, the hooks still see the plain bytes.
#[cfg(feature = "gzip")]
#[test]
fn compressed_messages_are_seen_plain() {
    use grpc_compio::codec::CompressionEncoding::Gzip;
    rt::test(|| {
        unary_events(Svc { gzip: true }, |c| {
            c.send_compressed(Gzip).accept_compressed(Gzip)
        })
    });
}

#[test]
fn client_reset_is_a_cancel() {
    rt::test(|| async {
        let rec = Recorder::default();
        let server = start(Svc::plain(), Server::builder().observer(rec.clone())).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let c = Client::new(endpoint.connect_lazy());
        // Connect first: the deadline is about the call, and a dial that
        // outlasts it under load would end the call before the server saw
        // it, leaving no events.
        c.inner().ready().await.unwrap();
        let mut req = Request::new(num(0));
        // Long enough for the call to reach the server on a loaded machine
        // (the handler sleeps an hour).
        req.set_timeout(Duration::from_millis(500));
        let err = c
            .unary(req, "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        let events = rec.ended().await;
        assert!(
            events.len() >= 2,
            "the server saw the call start and end: {events:?}"
        );
        // The client's reset and the server's own timer race.
        let tail = &events[events.len() - 2..];
        assert!(
            tail == [Event::Cancel, Event::End(Code::Cancelled)]
                || tail[1] == Event::End(Code::DeadlineExceeded),
            "{events:?}"
        );
        assert_eq!(
            events.iter().filter(|e| **e == Event::Cancel).count(),
            usize::from(tail[0] == Event::Cancel)
        );
        c.inner().close();
        server.shutdown().await;
    });
}

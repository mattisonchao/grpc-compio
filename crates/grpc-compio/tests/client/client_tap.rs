//! `ClientStream::tap`: a tap set by a wrapper around a channel sees each
//! event of a call in order (messages as plain bytes, the half-close, the
//! response headers and trailers), then the end. Runs on compio and under
//! the deterministic runtime.

use crate::common;

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use common::*;
use futures_util::StreamExt;
use grpc_compio::client::{CallTap, Channel, ClientStream, Endpoint, Grpc as Client, GrpcService};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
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

fn bytes(value: i64) -> Vec<u8> {
    num(value).encode_to_vec()
}

type Codec = ProstCodec<Num, Num>;

struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        #[cfg(feature = "gzip")]
        {
            use grpc_compio::codec::CompressionEncoding::Gzip;
            grpc = grpc.accept_compressed(Gzip).send_compressed(Gzip);
        }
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
            "/test.Svc/Fail" => {
                grpc.unary(call, |_req| async {
                    Err::<Response<Num>, _>(Status::not_found("nothing"))
                })
                .await
            }
            "/test.Svc/Double" => {
                grpc.streaming(call, |req| async move {
                    let s = req.into_inner();
                    Ok(Response::new(s.map(|n| n.map(|n| num(n.value * 2)))))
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
    Sent(Vec<u8>),
    HalfClose,
    Headers(Option<String>),
    Received(Vec<u8>),
    Trailers(Option<String>),
    End(Code),
}

#[derive(Clone, Default)]
struct Log(Rc<RefCell<Vec<Event>>>);

impl Log {
    fn push(&self, event: Event) {
        self.0.borrow_mut().push(event);
    }

    fn take(&self) -> Vec<Event> {
        std::mem::take(&mut self.0.borrow_mut())
    }
}

impl CallTap for Log {
    fn on_message_sent(&self, message: &[u8]) {
        self.push(Event::Sent(message.to_vec()));
    }

    fn on_half_close(&self) {
        self.push(Event::HalfClose);
    }

    fn on_headers(&self, headers: &MetadataMap) {
        let head = headers
            .get("x-head")
            .map(|v| v.to_str().unwrap().to_owned());
        self.push(Event::Headers(head));
    }

    fn on_message_received(&self, message: &[u8]) {
        self.push(Event::Received(message.to_vec()));
    }

    fn on_trailers(&self, trailers: &MetadataMap) {
        let status = trailers
            .get("grpc-status")
            .map(|v| v.to_str().unwrap().to_owned());
        self.push(Event::Trailers(status));
    }
}

/// A channel tapping every call into its log.
#[derive(Clone)]
struct Tapped {
    inner: Channel,
    log: Log,
}

impl GrpcService for Tapped {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let stream = self.inner.call(path, request, max_response_size).await?;
        stream.tap(self.log.clone());
        let log = self.log.clone();
        stream.on_end(move |status| log.push(Event::End(status.code())));
        Ok(stream)
    }
}

async fn setup() -> (Running, Client<Tapped>, Log) {
    let server = start(Svc, Server::builder()).await;
    let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
    let log = Log::default();
    let tapped = Tapped {
        inner: endpoint.connect_lazy(),
        log: log.clone(),
    };
    #[allow(unused_mut)]
    let mut client = Client::new(tapped);
    #[cfg(feature = "gzip")]
    {
        use grpc_compio::codec::CompressionEncoding::Gzip;
        client = client.send_compressed(Gzip).accept_compressed(Gzip);
    }
    (server, client, log)
}

#[test]
fn unary_events_in_order() {
    rt::test(|| async {
        let (server, c, log) = setup().await;
        c.unary(Request::new(num(7)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(
            log.take(),
            [
                Event::Sent(bytes(7)),
                Event::HalfClose,
                Event::Headers(Some("h".into())),
                Event::Received(bytes(7)),
                Event::Trailers(Some("0".into())),
                Event::End(Code::Ok),
            ]
        );
        // Trailers-Only: no headers, the one header block is the trailers.
        c.unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(
            log.take(),
            [
                Event::Sent(bytes(1)),
                Event::HalfClose,
                Event::Trailers(Some("5".into())),
                Event::End(Code::NotFound),
            ]
        );
        c.inner().inner.close();
        server.shutdown().await;
    });
}

#[test]
fn streaming_events() {
    rt::test(|| async {
        let (server, c, log) = setup().await;
        let input = futures_util::stream::iter((1..=3).map(num));
        let response = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        let out: Vec<_> = response
            .into_inner()
            .map(|n| n.unwrap().value)
            .collect()
            .await;
        assert_eq!(out, [2, 4, 6]);
        let events = log.take();
        let sent: Vec<_> = events
            .iter()
            .filter(|e| matches!(e, Event::Sent(_)))
            .cloned()
            .collect();
        assert_eq!(sent, [1, 2, 3].map(|i| Event::Sent(bytes(i))));
        let received: Vec<_> = events
            .iter()
            .filter(|e| matches!(e, Event::Received(_)))
            .cloned()
            .collect();
        assert_eq!(received, [2, 4, 6].map(|i| Event::Received(bytes(i))));
        let half_close = events.iter().position(|e| *e == Event::HalfClose).unwrap();
        let last_sent = events.iter().rposition(|e| matches!(e, Event::Sent(_)));
        assert!(last_sent.unwrap() < half_close, "{events:?}");
        let headers = events.iter().position(|e| matches!(e, Event::Headers(_)));
        let first_received = events.iter().position(|e| matches!(e, Event::Received(_)));
        assert!(headers.unwrap() < first_received.unwrap(), "{events:?}");
        assert_eq!(
            events[events.len() - 2..],
            [Event::Trailers(Some("0".into())), Event::End(Code::Ok)]
        );
        c.inner().inner.close();
        server.shutdown().await;
    });
}

#[test]
fn dropped_call_has_no_trailers() {
    rt::test(|| async {
        let (server, c, log) = setup().await;
        let input = futures_util::stream::pending::<Num>();
        let response = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        drop(response);
        // The task sending the requests holds the call until it stops.
        for _ in 0..100 {
            if log.0.borrow().len() >= 2 {
                break;
            }
            rt::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(
            log.take(),
            [Event::Headers(None), Event::End(Code::Cancelled)]
        );
        c.inner().inner.close();
        server.shutdown().await;
    });
}

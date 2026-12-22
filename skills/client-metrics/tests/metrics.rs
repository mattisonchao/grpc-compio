//! The client-metrics example end to end: each kind of call, and a failing
//! one, counted under go-grpc-prometheus's names. Runs on compio and on
//! compio-sim.

use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

use futures_util::StreamExt;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, GrpcMethod, Request, Response, Status, rt};
use skill_client_metrics::ClientMetrics;

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// A request to `method`, as a generated client makes it: naming its
/// method, so observers know the call's kind.
fn generated<T>(method: &'static str, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request
        .extensions_mut()
        .insert(GrpcMethod::new("test.Svc", method));
    request
}

struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Svc/Echo" => {
                grpc.unary(
                    call,
                    |req| async move { Ok(Response::new(req.into_inner())) },
                )
                .await
            }
            "/test.Svc/Fail" => {
                grpc.unary(call, |_req| async {
                    Err::<Response<Num>, _>(Status::not_found("nothing"))
                })
                .await
            }
            "/test.Svc/Sum" => {
                grpc.client_streaming(call, |req| async move {
                    let mut s: Streaming<Num> = req.into_inner();
                    let mut value = 0;
                    while let Some(n) = s.message().await? {
                        value += n.value;
                    }
                    Ok(Response::new(Num { value }))
                })
                .await
            }
            "/test.Svc/Count" => {
                grpc.server_streaming(call, |req| async move {
                    let n = req.into_inner().value;
                    let items: Vec<Result<Num, Status>> =
                        (0..n).map(|value| Ok(Num { value })).collect();
                    Ok(Response::new(futures_util::stream::iter(items)))
                })
                .await
            }
            "/test.Svc/Double" => {
                grpc.streaming(call, |req| async move {
                    let s: Streaming<Num> = req.into_inner();
                    Ok(Response::new(
                        s.map(|n| n.map(|n| Num { value: n.value * 2 })),
                    ))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// Fires once; the server stops when it does.
#[derive(Clone, Default)]
struct Stop(Rc<std::cell::RefCell<(bool, Option<Waker>)>>);

impl Stop {
    fn fire(&self) {
        let mut s = self.0.borrow_mut();
        s.0 = true;
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }

    async fn wait(self) {
        poll_fn(|cx| {
            let mut s = self.0.borrow_mut();
            if s.0 {
                Poll::Ready(())
            } else {
                s.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

#[test]
fn calls_are_counted_under_go_grpc_prometheus_names() {
    rt::test(|| async {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Stop::default();
        let mut server = Server::builder();
        let serving = rt::spawn(
            server
                .add_service(Svc)
                .listener(listener)
                .serve_with_shutdown(stop.clone().wait()),
        );

        let metrics = ClientMetrics::new();
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        let c = Client::new(channel.clone().observer(metrics.clone()));

        for value in 0..3 {
            c.unary(
                generated("Echo", Num { value }),
                "/test.Svc/Echo",
                Codec::default(),
            )
            .await
            .unwrap();
        }
        let err = c
            .unary(
                generated("Fail", Num { value: 1 }),
                "/test.Svc/Fail",
                Codec::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let input = futures_util::stream::iter((1..=4).map(|value| Num { value }));
        c.client_streaming(generated("Sum", input), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        let replies = c
            .server_streaming(
                generated("Count", Num { value: 5 }),
                "/test.Svc/Count",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(replies.into_inner().count().await, 5);
        let input = futures_util::stream::iter((1..=2).map(|value| Num { value }));
        let replies = c
            .streaming(
                generated("Double", input),
                "/test.Svc/Double",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(replies.into_inner().count().await, 2);

        let count = |name: &str, path: &str| metrics.counter(name, path, None);
        // (path, started, sent, received)
        for (path, started, sent, received) in [
            ("/test.Svc/Echo", 3, 3, 3),
            ("/test.Svc/Fail", 1, 1, 0),
            ("/test.Svc/Sum", 1, 4, 1),
            ("/test.Svc/Count", 1, 1, 5),
            ("/test.Svc/Double", 1, 2, 2),
        ] {
            assert_eq!(count("grpc_client_started_total", path), started, "{path}");
            assert_eq!(count("grpc_client_msg_sent_total", path), sent, "{path}");
            assert_eq!(
                count("grpc_client_msg_received_total", path),
                received,
                "{path}"
            );
            assert_eq!(count("grpc_client_handled_total", path), started, "{path}");
        }
        assert_eq!(
            metrics.counter(
                "grpc_client_handled_total",
                "/test.Svc/Fail",
                Some(Code::NotFound)
            ),
            1
        );

        let text = metrics.render();
        for line in [
            "# TYPE grpc_client_started_total counter",
            r#"grpc_client_started_total{grpc_method="Echo",grpc_service="test.Svc",grpc_type="unary"} 3"#,
            r#"grpc_client_msg_sent_total{grpc_method="Sum",grpc_service="test.Svc",grpc_type="client_stream"} 4"#,
            r#"grpc_client_msg_received_total{grpc_method="Count",grpc_service="test.Svc",grpc_type="server_stream"} 5"#,
            r#"grpc_client_handled_total{grpc_code="OK",grpc_method="Double",grpc_service="test.Svc",grpc_type="bidi_stream"} 1"#,
            r#"grpc_client_handled_total{grpc_code="NotFound",grpc_method="Fail",grpc_service="test.Svc",grpc_type="unary"} 1"#,
            "# TYPE grpc_client_handling_seconds histogram",
            r#"grpc_client_handling_seconds_bucket{grpc_method="Echo",grpc_service="test.Svc",grpc_type="unary",le="+Inf"} 3"#,
            r#"grpc_client_handling_seconds_count{grpc_method="Echo",grpc_service="test.Svc",grpc_type="unary"} 3"#,
        ] {
            assert!(
                text.lines().any(|l| l == line),
                "missing {line:?} in\n{text}"
            );
        }

        channel.close();
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

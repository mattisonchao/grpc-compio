//! A test service and a server to run it.

#![allow(dead_code)]

use std::cell::RefCell;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Response, Status, rt};

mod logs;
#[allow(unused_imports)]
pub use logs::*;

#[derive(Clone, PartialEq, prost::Message)]
pub struct Num {
    #[prost(int64, tag = "1")]
    pub value: i64,
}

pub fn num(value: i64) -> Num {
    Num { value }
}

pub fn bytes(value: i64) -> Vec<u8> {
    prost::Message::encode_to_vec(&num(value))
}

pub type Codec = ProstCodec<Num, Num>;

/// `test.Svc`: echoes with a response header, fails with trailer
/// metadata, streams both ways, or streams forever.
pub struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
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
                    let mut status = Status::new(Code::NotFound, "nothing here");
                    status
                        .metadata_mut()
                        .insert("x-trail", MetadataValue::from_static("t"));
                    Err::<Response<Num>, _>(status)
                })
                .await
            }
            "/test.Svc/Double" => {
                grpc.streaming(call, |req| async move {
                    let s: Streaming<Num> = req.into_inner();
                    Ok(Response::new(s.map(|n| n.map(|n| num(n.value * 2)))))
                })
                .await
            }
            "/test.Svc/Forever" => {
                grpc.server_streaming(call, |_req| async move {
                    let stream = futures_util::stream::unfold(0, |i| async move {
                        rt::sleep(Duration::from_millis(10)).await;
                        Some((Ok(num(i)), i + 1))
                    });
                    Ok(Response::new(Box::pin(stream)))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

#[derive(Clone, Default)]
pub struct Trigger(Rc<RefCell<(bool, Option<Waker>)>>);

impl Trigger {
    pub fn fire(&self) {
        let mut s = self.0.borrow_mut();
        s.0 = true;
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }

    pub async fn wait(self) {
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

pub struct Running {
    pub addr: SocketAddr,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

impl Running {
    pub async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }

    pub fn channel(&self) -> Channel {
        Endpoint::from_shared(format!("http://{}", self.addr))
            .unwrap()
            .connect_lazy()
    }
}

pub async fn start(server: Server) -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let mut server = server;
    let router = server.add_service(Svc);
    let serving = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    Running {
        addr,
        stop,
        serving,
    }
}

/// Waits until `done` holds, for up to 5 s of (possibly simulated) time.
pub async fn settle(mut done: impl FnMut() -> bool) {
    for _ in 0..500 {
        if done() {
            return;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    assert!(done(), "never settled");
}

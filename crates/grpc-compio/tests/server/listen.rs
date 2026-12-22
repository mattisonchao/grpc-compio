//! `Server::listen`: the address a server listens on. `PerSlot` binds it on
//! every slot; a single server's `serve(addr)` must name the same address.

use std::net::SocketAddr;

use bytes::Bytes;
use grpc_compio::server::{Call, Server, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Status, rt};

use crate::common::{Trigger, call, connect, request};

/// Answers every call with OK.
struct Okay;

impl Service for Okay {
    async fn call(&self, _call: Call) -> Status {
        Status::ok("")
    }
}

/// An address on a port nothing holds now.
fn free_addr() -> SocketAddr {
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    probe.local_addr().unwrap()
}

#[test]
fn serve_on_the_listen_address_works() {
    rt::test(|| async {
        let addr = free_addr();
        let stop = Trigger::default();
        let serving = rt::spawn(
            Server::builder()
                .listen(addr)
                .listen(addr)
                .fallback(Okay)
                .serve_with_shutdown(stop.clone().wait()),
        );
        let mut h2 = loop {
            if rt::TcpStream::connect(addr).await.is_ok() {
                break connect(addr).await;
            }
            rt::sleep(std::time::Duration::from_millis(5)).await;
        };
        let answer = call(&mut h2, request("/test.Any/Call", &[]), Bytes::new()).await;
        assert_eq!(answer.code(), Code::Ok);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn serve_on_another_address_than_listen_is_config_error() {
    rt::test(|| async {
        let (listen, other) = (free_addr(), free_addr());
        let served = Server::builder()
            .listen(other)
            .listen(listen)
            .fallback(Okay)
            .serve()
            .await;
        match served {
            Err(Error::Config(message)) => {
                assert!(message.contains(&listen.to_string()), "{message}");
                assert!(message.contains(&other.to_string()), "{message}");
            }
            other => panic!("expected Error::Config, got {other:?}"),
        }
        // Nothing was bound.
        drop(std::net::TcpListener::bind(other).expect("still free"));
    });
}

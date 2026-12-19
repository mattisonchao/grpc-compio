//! Overload protection: the most connections a core serves, the most calls
//! a connection runs (the rest wait, deadlines running), and load shedding
//! with `RESOURCE_EXHAUSTED`.

use crate::common;

use std::net::SocketAddr;
use std::time::Duration;

use common::script::{path, script};
use common::{call, connect, framed, request};
use grpc_compio::server::Call;
use grpc_compio::transport::Server;
use grpc_compio::{Code, Status, rt};

/// Echoes the request.
fn echo() -> common::script::Script {
    script(|mut call: Call| async move {
        match call.requests.next().await {
            Ok(Some(message)) => {
                let _ = call.responses.send(message).await;
                Status::ok("")
            }
            Ok(None) => Status::ok(""),
            Err(status) => status,
        }
    })
}

/// One echo call on a new connection: its answer's code, or `None` when
/// the server closed the connection before answering.
async fn call_on_new_connection(addr: SocketAddr) -> Option<Code> {
    let attempt = async {
        let io = rt::TcpStream::connect(addr).await.ok()?;
        let (send, conn) = h2::client::handshake(io).await.ok()?;
        rt::spawn(async move {
            let _ = conn.await;
        })
        .detach();
        let mut send = send.ready().await.ok()?;
        let (response, mut stream) = send.send_request(request(&path("Echo"), &[]), false).ok()?;
        stream.send_data(framed(b"hi"), true).ok()?;
        let response = response.await.ok()?;
        let mut body = response.into_body();
        while let Some(chunk) = body.data().await {
            chunk.ok()?;
        }
        let trailers = body.trailers().await.ok()??;
        Some(Status::from_header_map(&trailers)?.code())
    };
    rt::timeout(Duration::from_secs(5), attempt)
        .await
        .expect("the server answers or closes within 5 s")
}

#[test]
fn connections_past_the_limit_are_closed_until_one_ends() {
    rt::test(|| async {
        let server = common::start(echo(), Server::builder().max_connections(2)).await;
        let mut a = connect(server.addr).await;
        let mut b = connect(server.addr).await;
        let hi = || framed(b"hi");
        assert_eq!(
            call(&mut a, request(&path("Echo"), &[]), hi()).await.code(),
            Code::Ok
        );
        assert_eq!(
            call(&mut b, request(&path("Echo"), &[]), hi()).await.code(),
            Code::Ok
        );

        // The third is closed at accept, before HTTP/2 starts.
        assert_eq!(call_on_new_connection(server.addr).await, None);
        assert_eq!(call_on_new_connection(server.addr).await, None);
        // The two served go on.
        assert_eq!(
            call(&mut a, request(&path("Echo"), &[]), hi()).await.code(),
            Code::Ok
        );

        // Once one closes, a new connection is served again.
        drop(a);
        let until = rt::now() + Duration::from_secs(5);
        loop {
            match call_on_new_connection(server.addr).await {
                Some(code) => break assert_eq!(code, Code::Ok),
                None if rt::now() < until => rt::sleep(Duration::from_millis(10)).await,
                None => panic!("no connection served after one closed"),
            }
        }
        assert_eq!(
            call(&mut b, request(&path("Echo"), &[]), hi()).await.code(),
            Code::Ok
        );
        server.shutdown().await;
    });
}

#[test]
fn a_full_server_still_shuts_down() {
    rt::test(|| async {
        let server = common::start(echo(), Server::builder().max_connections(1)).await;
        let mut a = connect(server.addr).await;
        let answer = call(&mut a, request(&path("Echo"), &[]), framed(b"hi")).await;
        assert_eq!(answer.code(), Code::Ok);
        assert_eq!(call_on_new_connection(server.addr).await, None);
        // GOAWAY reaches the connection it serves; the server returns.
        rt::timeout(Duration::from_secs(5), server.shutdown())
            .await
            .expect("shutdown with a full server");
    });
}

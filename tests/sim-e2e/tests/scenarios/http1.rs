//! HTTP/1.1 (`accept_http1`) on a simulated node: an adapter's answers to
//! `GET` and `HEAD` on one kept-alive connection, then the idle connection
//! closed after the handshake timeout, on the simulator's clock, and
//! hyper's timer tasks gone with the connections.

use std::time::Duration;

use bytes::Bytes;
use grpc_compio::rt::sim::{self, Cluster, NodeCx};
use grpc_compio::rt::{self};
use grpc_compio::server::{Adapt, HttpAdapter, Routes, Server};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// How long an idle connection is kept.
const IDLE: Duration = Duration::from_secs(5);

/// Answers every request with `pong`.
struct Pong;

impl HttpAdapter for Pong {
    fn adapt(&self, _head: &mut http::request::Parts) -> Adapt {
        Adapt::Respond(http::Response::new(Bytes::from_static(b"pong")))
    }
}

#[test]
fn http1_answers_and_closes_an_idle_connection() {
    rt::test(|| async {
        let cluster = Cluster::builder()
            .nodes(1)
            .name("web")
            .start(|_node: NodeCx| async move {
                Server::builder()
                    .accept_http1(true)
                    .handshake_timeout(IDLE)
                    .http_adapter(Pong)
                    .add_routes(Routes::default())
            })
            .await
            .unwrap();
        let timers = sim::hyper_timers();
        let mut tcp = rt::TcpStream::connect(cluster[0].addr()).await.unwrap();
        let pong = "HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\npong";
        let head = "HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\n";
        for (request, answer) in [("GET", pong), ("HEAD", head), ("GET", pong)] {
            let request = format!("{request} / HTTP/1.1\r\nhost: web\r\n\r\n");
            tcp.write_all(request.as_bytes()).await.unwrap();
            tcp.flush().await.unwrap();
            let mut got = vec![0; answer.len()];
            tcp.read_exact(&mut got).await.unwrap();
            assert_eq!(String::from_utf8(got).unwrap(), answer);
        }
        // An idle kept-alive connection holds one timer task, its head's
        // read timeout, re-armed for each request rather than made anew.
        assert_eq!(sim::hyper_timers() - timers, 1);
        // Idle now: closed at the handshake timeout, which started on the
        // server as the answer left, a network delay before it came here.
        let idle = rt::now();
        let mut rest = Vec::new();
        rt::timeout(IDLE * 2, tcp.read_to_end(&mut rest))
            .await
            .expect("the idle connection closes")
            .unwrap();
        assert!(rest.is_empty());
        drop(tcp);
        let waited = idle.elapsed();
        let early = Duration::from_millis(100);
        assert!(
            waited >= IDLE - early && waited < IDLE + early,
            "{waited:?}"
        );
        // Gone with the connection, and none pile up over many of them.
        rt::sleep(Duration::from_millis(100)).await;
        assert_eq!(sim::hyper_timers(), timers);
        for _ in 0..20 {
            let mut tcp = rt::TcpStream::connect(cluster[0].addr()).await.unwrap();
            tcp.write_all(b"GET / HTTP/1.1\r\nhost: web\r\nconnection: close\r\n\r\n")
                .await
                .unwrap();
            tcp.flush().await.unwrap();
            let mut answer = Vec::new();
            tcp.read_to_end(&mut answer).await.unwrap();
            assert!(
                answer.ends_with(b"pong"),
                "{:?}",
                String::from_utf8_lossy(&answer)
            );
        }
        rt::sleep(Duration::from_millis(100)).await;
        assert_eq!(sim::hyper_timers(), timers);
    });
}

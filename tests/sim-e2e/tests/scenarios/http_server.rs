//! `HttpServer` on slots of a simulated machine: requests on a kept-alive
//! connection, the connection closed once idle for the handshake timeout
//! (on the simulator's clock), and a shutdown that lets a running request
//! finish and closes its connection after it.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use compio_sim::{machine, process};
use grpc_compio::rt::{self, sim};
use grpc_compio::server::{HttpBody, HttpServer, Slots};
use http::{Request, Response};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PORT: u16 = 8080;
const SLOTS: usize = 2;
const IDLE: Duration = Duration::from_secs(5);
/// How long `/slow` takes to answer.
const SLOW: Duration = Duration::from_secs(2);

/// Starts slots with an `HttpServer` on a machine of their own: `/slot`
/// answers with the slot's id, `/slow` after [`SLOW`]. Once `/slow` has
/// started, the slots shut down.
fn start() -> IpAddr {
    let host = machine::add("web", machine::add_datacenter());
    process::Builder::new("web")
        .machine(host)
        .cores(SLOTS)
        .spawn(|| async {
            let started = Arc::new(AtomicBool::new(false));
            let marks = started.clone();
            let handle = Slots::new("web", SLOTS)
                .add_server(move |slot| {
                    let id = slot.id().get();
                    let marks = marks.clone();
                    HttpServer::builder()
                        .listen(SocketAddr::from(([0, 0, 0, 0], PORT)))
                        .handshake_timeout(IDLE)
                        .add_service("/slot", async move |_: Request<HttpBody>| {
                            Response::new(HttpBody::from(id.to_string()))
                        })
                        .add_service("/slow", async move |_: Request<HttpBody>| {
                            marks.store(true, Ordering::SeqCst);
                            rt::sleep(SLOW).await;
                            Response::new(HttpBody::from("done"))
                        })
                })
                .serve();
            while !started.load(Ordering::SeqCst) {
                rt::sleep(Duration::from_millis(10)).await;
            }
            handle.shutdown();
            handle.await.expect("the slots stop cleanly");
        });
    host.ip()
}

/// Connects to the slots once they listen.
async fn connect(addr: SocketAddr) -> rt::TcpStream {
    loop {
        if let Ok(tcp) = rt::TcpStream::connect(addr).await {
            return tcp;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
}

/// Reads one response with a length; `None` if the connection closed.
async fn answer(tcp: &mut rt::TcpStream) -> Option<(String, String)> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        tcp.read_exact(&mut byte).await.ok()?;
        head.push(byte[0]);
    }
    let head = String::from_utf8(head).unwrap();
    let len: usize = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length: "))
        .map_or(0, |len| len.parse().unwrap());
    let mut body = vec![0; len];
    tcp.read_exact(&mut body).await.ok()?;
    Some((head, String::from_utf8(body).unwrap()))
}

async fn send(tcp: &mut rt::TcpStream, request: &str) {
    tcp.write_all(request.as_bytes()).await.unwrap();
    tcp.flush().await.unwrap();
}

#[test]
fn http_server_on_slots_idles_out_and_shuts_down_after_a_running_request() {
    rt::test(|| async {
        let addr = SocketAddr::new(start(), PORT);
        let timers = sim::hyper_timers();
        let mut kept = connect(addr).await;
        for _ in 0..3 {
            send(&mut kept, "GET /slot HTTP/1.1\r\nhost: web\r\n\r\n").await;
            let (head, body) = answer(&mut kept).await.expect("an answer");
            assert!(head.starts_with("HTTP/1.1 200"), "{head}");
            assert!(body.parse::<usize>().unwrap() < SLOTS, "{body}");
        }
        // Idle now: closed at the handshake timeout.
        let idle = rt::now();
        let mut rest = Vec::new();
        rt::timeout(IDLE * 2, kept.read_to_end(&mut rest))
            .await
            .expect("the idle connection closes")
            .unwrap();
        assert!(rest.is_empty());
        let waited = idle.elapsed();
        let early = Duration::from_millis(100);
        assert!(
            waited >= IDLE - early && waited < IDLE + early,
            "{waited:?}"
        );
        drop(kept);
        rt::sleep(Duration::from_millis(100)).await;
        assert_eq!(sim::hyper_timers(), timers);

        // The slots shut down once `/slow` runs: it still answers, and its
        // connection closes after it.
        let mut slow = connect(addr).await;
        let asked = rt::now();
        send(&mut slow, "GET /slow HTTP/1.1\r\nhost: web\r\n\r\n").await;
        let (head, body) = answer(&mut slow)
            .await
            .expect("the running request finishes");
        assert!(asked.elapsed() >= SLOW, "{:?}", asked.elapsed());
        assert!(head.starts_with("HTTP/1.1 200"), "{head}");
        assert!(head.contains("connection: close"), "{head}");
        assert_eq!(body, "done");
        let mut rest = Vec::new();
        rt::timeout(Duration::from_secs(5), slow.read_to_end(&mut rest))
            .await
            .expect("the connection closes")
            .unwrap();
        // Nothing listens any more.
        rt::sleep(Duration::from_millis(100)).await;
        assert!(rt::TcpStream::connect(addr).await.is_err());
    });
}

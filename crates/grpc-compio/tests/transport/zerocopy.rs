//! Zero-copy sends (`tcp_tx_zerocopy` on `Server` and `Endpoint`): with it
//! on at both ends, messages small and large, around the threshold and far
//! past it, arrive whole and in order both ways. Once at C++'s 16 KiB
//! threshold, once with every write zero-copy (most writes are then waiting
//! for their buffers at once, past the per-connection cap). On compio
//! (io_uring `SEND_ZC`, where the kernel has it) and on compio-sim (which
//! sends the ordinary way).

use futures_util::{StreamExt, stream};
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::{Outgoing, ProstCodec, Streaming};
use grpc_compio::server::{Call, Grpc, NamedService, PerCoreServer, Server, Service};
use grpc_compio::{Request, Response, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Blob {
    #[prost(uint32, tag = "1")]
    seq: u32,
    #[prost(bytes = "vec", tag = "2")]
    data: Vec<u8>,
}

/// Message `seq`, of `len` bytes that tell it apart from its neighbours.
fn blob(seq: u32, len: usize) -> Blob {
    Blob {
        seq,
        data: (0..len).map(|i| ((i as u32 + seq) % 251) as u8).collect(),
    }
}

type Codec = ProstCodec<Blob, Blob>;

/// Sizes around the 16 KiB threshold and well past it, small ones between.
const SIZES: [usize; 9] = [
    0,
    10,
    16 * 1024 - 1,
    16 * 1024,
    16 * 1024 + 1,
    100_000,
    3,
    1 << 20,
    300_000,
];

/// Echoes every message of a bidirectional stream.
struct Echo;

impl NamedService for Echo {
    const NAME: &'static str = "test.Zc";
}

impl Service for Echo {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        grpc.streaming(call, |req| async move {
            let s: Streaming<Blob> = req.into_inner();
            Ok(Response::new(s.map(|m| m.map(Outgoing::from))))
        })
        .await
    }
}

/// Sends every size three times on one stream to the server at `addr`,
/// zero-copy past `threshold`, and checks every echo.
async fn exchange(addr: std::net::SocketAddr, threshold: usize) {
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .tcp_tx_zerocopy(threshold);
    let c = Client::new(endpoint.connect_lazy());
    let messages: Vec<Blob> = (0..3)
        .flat_map(|_| SIZES)
        .enumerate()
        .map(|(seq, len)| blob(seq as u32, len))
        .collect();
    let requests = stream::iter(messages.clone());
    let response = c
        .streaming(Request::new(requests), "/test.Zc/Echo", Codec::default())
        .await
        .unwrap();
    let mut echoes = response.into_inner();
    for sent in &messages {
        let echo = echoes
            .message()
            .await
            .unwrap()
            .expect("an echo per message");
        assert!(echo == *sent, "message {} came back changed", sent.seq);
    }
    assert!(echoes.message().await.unwrap().is_none());
    c.inner().close();
}

/// Serves [`Echo`] with zero-copy past `threshold`, and runs [`exchange`].
fn round_trip(threshold: usize) {
    rt::test(|| async move {
        let run = async move {
            let server = PerCoreServer::start(1, "127.0.0.1:0".parse().unwrap(), move |_core| {
                Server::builder()
                    .tcp_tx_zerocopy(threshold)
                    .add_service(Echo)
            })
            .await
            .unwrap();
            exchange(server.local_addr().unwrap(), threshold).await;
            server.shutdown();
            server.wait().await.unwrap();
        };
        #[cfg(not(compio_sim))]
        run.await;
        // On compio-sim the server's core is a simulated process's.
        #[cfg(compio_sim)]
        {
            let process = compio_sim::process::Builder::new("server").cores(1);
            crate::common::on_process(process, run).join().await;
        }
    });
}

#[test]
fn messages_arrive_whole_with_zero_copy_past_16_kib() {
    round_trip(16 * 1024);
}

#[test]
fn messages_arrive_whole_with_every_write_zero_copy() {
    round_trip(1);
}

#[test]
fn zero_copy_is_off_unless_asked() {
    // `None` turns it off again; the builders take a plain number too.
    let _ = Server::builder()
        .tcp_tx_zerocopy(16 * 1024)
        .tcp_tx_zerocopy(None);
    let _ = Endpoint::from_static("http://127.0.0.1:1")
        .tcp_tx_zerocopy(Some(1))
        .tcp_tx_zerocopy(None);
}

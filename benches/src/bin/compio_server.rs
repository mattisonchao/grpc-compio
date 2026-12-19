//! The grpc-compio benchmark server: one compio runtime per core, each with
//! its own listener on the same port (`SO_REUSEPORT`).
//!
//! ```text
//! cargo run --release -p benches --bin compio-server -- --addr 127.0.0.1:50051 --threads 4
//! ```

use std::sync::mpsc;

use futures_util::stream::{self, LocalBoxStream, StreamExt};
use grpc_compio::codec::Streaming;
use grpc_compio::transport::{Listener, ListenerOptions, Server};
use grpc_compio::{Request, Response, Status};

use benches::Options;
use pb::bench_server::{Bench, BenchServer};
use pb::{Payload, StreamRequest};

#[allow(missing_docs)]
mod pb {
    grpc_compio::include_proto!("bench");
}

struct BenchService;

impl Bench for BenchService {
    async fn unary(&self, request: Request<Payload>) -> Result<Response<Payload>, Status> {
        Ok(Response::new(request.into_inner()))
    }

    type ServerStreamStream = stream::RepeatWith<Box<dyn FnMut() -> Result<Payload, Status>>>;

    async fn server_stream(
        &self,
        request: Request<StreamRequest>,
    ) -> Result<Response<Self::ServerStreamStream>, Status> {
        let payload = Payload {
            body: vec![0; request.into_inner().size as usize],
        };
        let next: Box<dyn FnMut() -> Result<Payload, Status>> =
            Box::new(move || Ok(payload.clone()));
        Ok(Response::new(stream::repeat_with(next)))
    }

    type PingPongStream = LocalBoxStream<'static, Result<Payload, Status>>;

    async fn ping_pong(
        &self,
        request: Request<Streaming<Payload>>,
    ) -> Result<Response<Self::PingPongStream>, Status> {
        Ok(Response::new(request.into_inner().boxed_local()))
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = Options::from_args()?;
    // Each core binds after the one before it, so the first bind still
    // fails if the port is really in use.
    let mut cores = Vec::new();
    for core in 0..options.threads {
        let options = options.clone();
        let (bound, is_bound) = mpsc::channel();
        cores.push(
            std::thread::Builder::new()
                .name(format!("server-{core}"))
                .spawn(move || {
                    let runtime = compio::runtime::Runtime::new().expect("compio runtime");
                    runtime.block_on(async {
                        let result =
                            Listener::bind(options.addr, ListenerOptions::new().reuse_port(true))
                                .await;
                        let listener = match result {
                            Ok(listener) => {
                                bound.send(Ok(())).unwrap();
                                listener
                            }
                            Err(e) => {
                                bound.send(Err(e.to_string())).unwrap();
                                return;
                            }
                        };
                        let mut server =
                            Server::builder().http2_adaptive_window(benches::adaptive_window());
                        if let Some(layer) = benches::bench_layer() {
                            server = server.layer(layer);
                        }
                        let served = server
                            .add_service(BenchServer::new(BenchService))
                            .serve_with_listener(listener, std::future::pending())
                            .await;
                        if let Err(e) = served {
                            eprintln!("server-{core}: {e}");
                        }
                    })
                })?,
        );
        is_bound.recv()??;
    }
    eprintln!(
        "grpc-compio benchmark server on {} with {} cores",
        options.addr, options.threads
    );
    for core in cores {
        let _ = core.join();
    }
    Ok(())
}

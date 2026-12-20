//! The tonic benchmark server, as a baseline: tonic 0.14 on a tokio
//! multi-thread runtime with one worker per core.
//!
//! ```text
//! cargo run --release -p benches --features tonic --bin tonic-server -- --threads 4
//! ```

use std::pin::Pin;

use futures_util::stream::{self, Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};

use benches::Options;
use pb::bench_server::{Bench, BenchServer};
use pb::{Payload, StreamRequest};

#[allow(missing_docs)]
mod pb {
    include!(concat!(env!("OUT_DIR"), "/tonic/bench.rs"));
}

type PayloadStream = Pin<Box<dyn Stream<Item = Result<Payload, Status>> + Send>>;

struct BenchService;

#[tonic::async_trait]
impl Bench for BenchService {
    async fn unary(&self, request: Request<Payload>) -> Result<Response<Payload>, Status> {
        Ok(Response::new(request.into_inner()))
    }

    type ServerStreamStream = PayloadStream;

    async fn server_stream(
        &self,
        request: Request<StreamRequest>,
    ) -> Result<Response<Self::ServerStreamStream>, Status> {
        let payload = Payload {
            body: vec![0; request.into_inner().size as usize],
        };
        Ok(Response::new(
            stream::repeat_with(move || Ok(payload.clone())).boxed(),
        ))
    }

    type PingPongStream = PayloadStream;

    async fn ping_pong(
        &self,
        request: Request<Streaming<Payload>>,
    ) -> Result<Response<Self::PingPongStream>, Status> {
        Ok(Response::new(request.into_inner().boxed()))
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = Options::from_args()?;
    options.h2_without_routing("tonic")?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(options.threads)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        eprintln!(
            "tonic benchmark server on {} with {} worker threads",
            options.addr, options.threads
        );
        tonic::transport::Server::builder()
            .add_service(BenchServer::new(BenchService))
            .serve(options.addr)
            .await
    })?;
    Ok(())
}

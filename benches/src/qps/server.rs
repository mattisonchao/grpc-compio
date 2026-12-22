//! The benchmark server: `grpc.testing.BenchmarkService` on every slot the
//! driver asks for, answering each request with a payload of the size it
//! names.

use std::net::SocketAddr;

use futures_util::stream::{self, LocalBoxStream, StreamExt};
use grpc_compio::codec::Streaming;
use grpc_compio::routing::Slot;
use grpc_compio::server::{PerSlot, PerSlotServer, Server};
use grpc_compio::{Request, Response, Status};

use super::pb::benchmark_service_server::{BenchmarkService, BenchmarkServiceServer};
use super::pb::{MemorySize, Payload, ServerConfig, ServerStats, SimpleRequest, SimpleResponse};
use super::{Times, cores};

type Responses = LocalBoxStream<'static, Result<SimpleResponse, Status>>;

fn response(request: &SimpleRequest) -> SimpleResponse {
    SimpleResponse {
        payload: Some(Payload {
            r#type: 0,
            body: vec![0; request.response_size.max(0) as usize],
        }),
        ..Default::default()
    }
}

/// The service: stateless, one per slot.
pub struct Bench;

impl BenchmarkService for Bench {
    async fn unary_call(
        &self,
        request: Request<SimpleRequest>,
    ) -> Result<Response<SimpleResponse>, Status> {
        Ok(Response::new(response(request.get_ref())))
    }

    type StreamingCallStream = Responses;

    /// Ping-pong: a response for each request.
    async fn streaming_call(
        &self,
        request: Request<Streaming<SimpleRequest>>,
    ) -> Result<Response<Responses>, Status> {
        let requests = request.into_inner();
        Ok(Response::new(
            requests.map(|r| r.map(|r| response(&r))).boxed_local(),
        ))
    }

    async fn streaming_from_client(
        &self,
        request: Request<Streaming<SimpleRequest>>,
    ) -> Result<Response<SimpleResponse>, Status> {
        let mut requests = request.into_inner();
        let mut last = SimpleRequest::default();
        while let Some(r) = requests.message().await? {
            last = r;
        }
        Ok(Response::new(response(&last)))
    }

    type StreamingFromServerStream = Responses;

    /// Responses as fast as the client takes them, until it cancels.
    async fn streaming_from_server(
        &self,
        request: Request<SimpleRequest>,
    ) -> Result<Response<Responses>, Status> {
        let one = response(request.get_ref());
        Ok(Response::new(
            stream::repeat_with(move || Ok(one.clone())).boxed_local(),
        ))
    }

    type StreamingBothWaysStream = Responses;

    async fn streaming_both_ways(
        &self,
        request: Request<Streaming<SimpleRequest>>,
    ) -> Result<Response<Responses>, Status> {
        self.streaming_call(request).await
    }

    async fn get_before_snapshot(
        &self,
        _request: Request<SimpleRequest>,
    ) -> Result<Response<MemorySize>, Status> {
        Err(Status::unimplemented("memory snapshots are not supported"))
    }
}

/// A running benchmark server and the times its statistics count from.
pub struct BenchServer {
    server: Option<PerSlotServer>,
    /// The port every slot listens on.
    pub port: u16,
    /// How many slots serve, reported to the driver as the server's cores.
    pub cores: usize,
    since: Times,
}

impl BenchServer {
    /// Starts a server for `config`: on its port (0 for any), on
    /// `async_server_threads` slots, or `core_limit`, or every slot.
    pub fn start(config: &ServerConfig) -> Result<BenchServer, Status> {
        if config.security_params.is_some() {
            return Err(Status::unimplemented(
                "TLS benchmark servers are not supported",
            ));
        }
        if config.server_type == super::pb::ServerType::AsyncGenericServer as i32 {
            return Err(Status::unimplemented(
                "generic (byte buffer) benchmark servers are not supported",
            ));
        }
        let n = [config.async_server_threads, config.core_limit]
            .into_iter()
            .find(|&n| n > 0)
            .map_or_else(cores, |n| n as usize);
        let addr: SocketAddr = format!("[::]:{}", config.port.max(0))
            .parse()
            .map_err(|e| Status::invalid_argument(format!("{e}")))?;
        let server = PerSlot::new(n)
            .serve(move |_slot: Slot| {
                [Server::builder()
                    .listen(addr)
                    .add_service(BenchmarkServiceServer::new(Bench))]
            })
            .map_err(|e| Status::unavailable(format!("can't serve: {e}")))?;
        Ok(BenchServer {
            port: server.local_addr().map_or(0, |addr| addr.port()),
            server: Some(server),
            cores: n,
            since: Times::now(),
        })
    }

    /// The statistics since the start or the last reset: wall-clock, user
    /// and system seconds, and the machine's CPU and idle ticks (for the
    /// driver's server CPU usage); `reset` starts a new period.
    pub fn mark(&mut self, reset: bool) -> ServerStats {
        let (time_elapsed, time_user, time_system) = self.since.since();
        let (total_cpu_time, idle_cpu_time) = self.since.machine_since();
        if reset {
            self.since = Times::now();
        }
        ServerStats {
            time_elapsed,
            time_user,
            time_system,
            total_cpu_time,
            idle_cpu_time,
            cq_poll_count: 0,
        }
    }
}

impl Drop for BenchServer {
    fn drop(&mut self) {
        if let Some(server) = self.server.take() {
            server.shutdown();
            // Joining waits for the slots; don't block the worker's slot.
            std::thread::spawn(move || {
                let _ = server.join();
            });
        }
    }
}

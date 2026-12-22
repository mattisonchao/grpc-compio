//! `grpc.testing.WorkerService`: how the driver starts servers and clients
//! on this worker, takes their statistics, and stops it.

use futures_util::stream::{self, LocalBoxStream, StreamExt};
use grpc_compio::codec::Streaming;
use grpc_compio::{Request, Response, Status};

use super::client::BenchClient;
use super::cores;
use super::pb::client_args::Argtype as ClientArg;
use super::pb::server_args::Argtype as ServerArg;
use super::pb::worker_service_server::WorkerService;
use super::pb::{
    ClientArgs, ClientStatus, CoreRequest, CoreResponse, ServerArgs, ServerStats, ServerStatus,
    Void,
};
use super::server::BenchServer;

type Statuses<T> = LocalBoxStream<'static, Result<T, Status>>;

/// The worker. `quit` runs when the driver asks it to stop.
pub struct Worker {
    quit: std::rc::Rc<dyn Fn()>,
}

impl Worker {
    /// A worker calling `quit` on `QuitWorker`.
    pub fn new(quit: impl Fn() + 'static) -> Self {
        Worker {
            quit: std::rc::Rc::new(quit),
        }
    }
}

/// The answer to each `ServerArgs`: the first sets the server up, each later
/// one is a mark. The server stops when the stream ends.
async fn server_status(
    server: &mut Option<BenchServer>,
    arg: ServerArgs,
) -> Result<ServerStatus, Status> {
    match arg.argtype {
        Some(ServerArg::Setup(config)) => {
            if server.is_some() {
                return Err(Status::failed_precondition("the server is set up already"));
            }
            let started = BenchServer::start(&config).await?;
            let status = ServerStatus {
                stats: Some(ServerStats::default()),
                port: i32::from(started.port),
                cores: started.cores as i32,
            };
            *server = Some(started);
            Ok(status)
        }
        Some(ServerArg::Mark(mark)) => {
            let running = server
                .as_mut()
                .ok_or_else(|| Status::failed_precondition("a mark before the setup"))?;
            Ok(ServerStatus {
                stats: Some(running.mark(mark.reset)),
                port: i32::from(running.port),
                cores: running.cores as i32,
            })
        }
        None => Err(Status::invalid_argument("empty ServerArgs")),
    }
}

async fn client_status(
    client: &mut Option<BenchClient>,
    arg: ClientArgs,
) -> Result<ClientStatus, Status> {
    match arg.argtype {
        Some(ClientArg::Setup(config)) => {
            if client.is_some() {
                return Err(Status::failed_precondition("the client is set up already"));
            }
            *client = Some(BenchClient::start(&config)?);
            Ok(ClientStatus {
                stats: Some(Default::default()),
            })
        }
        Some(ClientArg::Mark(mark)) => {
            let running = client
                .as_mut()
                .ok_or_else(|| Status::failed_precondition("a mark before the setup"))?;
            Ok(ClientStatus {
                stats: Some(running.mark(mark.reset)),
            })
        }
        None => Err(Status::invalid_argument("empty ClientArgs")),
    }
}

impl WorkerService for Worker {
    type RunServerStream = Statuses<ServerStatus>;

    async fn run_server(
        &self,
        request: Request<Streaming<ServerArgs>>,
    ) -> Result<Response<Self::RunServerStream>, Status> {
        let args = request.into_inner();
        let statuses = stream::unfold(
            (args, None::<BenchServer>, false),
            |(mut args, mut server, failed)| async move {
                if failed {
                    return None;
                }
                let arg = match args.message().await {
                    Ok(Some(arg)) => arg,
                    // The driver is done: the server stops with `server`.
                    Ok(None) => return None,
                    Err(status) => return Some((Err(status), (args, server, true))),
                };
                let status = server_status(&mut server, arg).await;
                let failed = status.is_err();
                Some((status, (args, server, failed)))
            },
        );
        Ok(Response::new(statuses.boxed_local()))
    }

    type RunClientStream = Statuses<ClientStatus>;

    async fn run_client(
        &self,
        request: Request<Streaming<ClientArgs>>,
    ) -> Result<Response<Self::RunClientStream>, Status> {
        let args = request.into_inner();
        let statuses = stream::unfold(
            (args, None::<BenchClient>, false),
            |(mut args, mut client, failed)| async move {
                if failed {
                    return None;
                }
                let arg = match args.message().await {
                    Ok(Some(arg)) => arg,
                    Ok(None) => return None,
                    Err(status) => return Some((Err(status), (args, client, true))),
                };
                let status = client_status(&mut client, arg).await;
                let failed = status.is_err();
                Some((status, (args, client, failed)))
            },
        );
        Ok(Response::new(statuses.boxed_local()))
    }

    async fn core_count(
        &self,
        _request: Request<CoreRequest>,
    ) -> Result<Response<CoreResponse>, Status> {
        Ok(Response::new(CoreResponse {
            cores: cores() as i32,
        }))
    }

    async fn quit_worker(&self, _request: Request<Void>) -> Result<Response<Void>, Status> {
        (self.quit)();
        Ok(Response::new(Void {}))
    }
}

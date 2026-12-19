//! grpc-compio's benchmark worker for gRPC's benchmark driver.
//!
//! ```text
//! qps-worker --driver_port=10400
//! QPS_WORKERS=localhost:10400,localhost:10401 qps_json_driver --scenarios_file=...
//! ```
//!
//! The driver (gRPC C++'s `qps_json_driver`) connects to `--driver_port` and
//! starts benchmark servers and clients on it; see `benches/qps/run.sh`.
//! It needs the real runtime; under the simulator it only says so.

#[cfg(grpc_compio_sim)]
fn main() {
    eprintln!("the benchmark worker needs the real runtime, not the simulator");
    std::process::exit(2);
}

#[cfg(not(grpc_compio_sim))]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    real::main()
}

#[cfg(not(grpc_compio_sim))]
mod real {
    use std::net::SocketAddr;
    use std::time::Duration;

    use benches::qps::pb::worker_service_server::WorkerServiceServer;
    use benches::qps::worker::Worker;
    use grpc_compio::transport::Server;

    pub(crate) fn main() -> Result<(), Box<dyn std::error::Error>> {
        compio::runtime::Runtime::new()?.block_on(serve())
    }

    async fn serve() -> Result<(), Box<dyn std::error::Error>> {
        let mut port: u16 = 10400;
        for arg in std::env::args().skip(1) {
            let Some(flag) = arg.strip_prefix("--") else {
                return Err(format!("unexpected argument {arg:?}").into());
            };
            match flag.split_once('=') {
                Some(("driver_port", v)) => port = v.parse()?,
                // Flags of other workers' command lines that don't apply here.
                Some(("server_port" | "credential_type", _)) => {}
                _ => return Err(format!("unknown flag {arg:?}").into()),
            }
        }
        let addr: SocketAddr = format!("[::]:{port}").parse()?;
        eprintln!("grpc-compio benchmark worker on {addr}");
        let worker = Worker::new(|| {
            // Answer the driver first, then stop.
            std::thread::spawn(|| {
                std::thread::sleep(Duration::from_millis(200));
                std::process::exit(0);
            });
        });
        Server::builder()
            .add_service(WorkerServiceServer::new(worker))
            .serve(addr)
            .await?;
        Ok(())
    }
}

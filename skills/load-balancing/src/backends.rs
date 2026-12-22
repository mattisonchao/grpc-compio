//! Three backends on `127.0.0.1:50061` to `50063`, each answering
//! `lb.Who/Name` with its own name.
//!
//! ```text
//! cargo run -p skill-load-balancing --bin lb-backends
//! ```

use grpc_compio::server::Server;
use grpc_compio::{Request, Response, Status};

use lb::who_server::{Who, WhoServer};
use lb::{NameReply, NameRequest};

#[allow(missing_docs)]
pub mod lb {
    grpc_compio::include_proto!("lb");
}

/// The ports the backends listen on; the client dials the same.
const PORTS: [u16; 3] = [50061, 50062, 50063];

struct Backend {
    name: String,
}

impl Who for Backend {
    async fn name(&self, _request: Request<NameRequest>) -> Result<Response<NameReply>, Status> {
        Ok(Response::new(NameReply {
            backend: self.name.clone(),
        }))
    }
}

#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut serving = Vec::new();
    for port in PORTS {
        let addr = format!("127.0.0.1:{port}").parse()?;
        let backend = Backend {
            name: format!("backend-{port}"),
        };
        println!("{} listening on {addr}", backend.name);
        serving.push(compio::runtime::spawn(async move {
            Server::builder()
                .listen(addr)
                .add_service(WhoServer::new(backend))
                .serve()
                .await
        }));
    }
    for server in serving {
        server.await??;
    }
    Ok(())
}

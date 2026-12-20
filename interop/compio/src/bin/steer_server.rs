//! A steered grpc-compio server for the steering interop
//! (scripts/interop/steer.sh): `grpc.testing.TestService/EmptyCall` on
//! several cores, routed by the `x-route-key` header (key `k` lives on core
//! `k % cores`), so stock clients can learn the owner from the
//! `compio-owner-core` hint and steer with `CONNECT core-K`.
//!
//! interop-steer-server --port=10000 [--cores=4] [--use_tls --test_certs_dir=DIR]
//!
//! Every response says, in its headers, where the call ran and what the
//! client sent:
//!
//! - `x-served-core`: the core that ran the handler (the key's owner);
//! - `x-authority`: the call's `:authority`, which a steered client must
//!   keep as the server's real name, never `core-K`.
//!
//! Other methods answer `UNIMPLEMENTED`.

use std::net::SocketAddr;

use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::routing::{Core, CoreId, Lookup, Placement, Route, RouteKey};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Server, serve_per_core};
use grpc_compio::transport::{Identity, ServerTlsConfig};
use grpc_compio::{Request, Response, Status};
use grpc_compio_interop::pb::Empty;
use grpc_compio_interop::{Flags, test_cert};

/// The request header that carries a call's route key.
const KEY_HEADER: &str = "x-route-key";

/// Key `k` lives on core `k % cores`, so a test knows each key's owner.
#[derive(Clone, Copy)]
struct Modulo(u32);

impl Placement for Modulo {
    fn lookup(&self, key: RouteKey) -> Lookup {
        let core = key.get() % u64::from(self.0);
        Lookup::Core(CoreId::new(
            u32::try_from(core).expect("below the core count"),
        ))
    }
}

/// Routes by `x-route-key` (a decimal); a call without it runs where it
/// arrives, and a bad key is refused.
fn by_key(_path: &str, metadata: &MetadataMap) -> Route {
    match metadata
        .get(KEY_HEADER)
        .map(|v| v.to_str().map(str::parse::<u64>))
    {
        None => Route::Here,
        Some(Ok(Ok(key))) => Route::Key(RouteKey::from(key)),
        Some(_) => Route::Reject(Status::invalid_argument("bad x-route-key")),
    }
}

/// `TestService` with `EmptyCall` only, answering where it ran.
struct Steered {
    core: u32,
}

impl NamedService for Steered {
    const NAME: &'static str = "grpc.testing.TestService";
}

impl Service for Steered {
    async fn call(&self, call: Call) -> Status {
        if call.path() != "/grpc.testing.TestService/EmptyCall" {
            return Status::unimplemented(format!("{} is not served here", call.path()));
        }
        let core = self.core;
        let authority = call.authority().unwrap_or_default().to_owned();
        Grpc::new(ProstCodec::<Empty, Empty>::default())
            .unary(call, move |_request: Request<Empty>| async move {
                let mut response = Response::new(Empty {});
                let metadata = response.metadata_mut();
                metadata.insert("x-served-core", MetadataValue::from(core));
                if let Ok(value) = MetadataValue::try_from(authority.as_str()) {
                    metadata.insert("x-authority", value);
                }
                Ok(response)
            })
            .await
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let flags = Flags::from_env()?;
    let port: u16 = flags.num("port", 10000)?;
    let cores: usize = flags.num("cores", 4)?;
    if cores == 0 {
        return Err("--cores must be at least 1".into());
    }
    let tls = if flags.bool("use_tls", false) {
        let identity = Identity::from_pem(
            test_cert(&flags, "server1.pem")?,
            test_cert(&flags, "server1.key")?,
        );
        Some(ServerTlsConfig::new().identity(identity))
    } else {
        None
    };
    let addr: SocketAddr = format!("[::]:{port}").parse()?;
    let server = serve_per_core(cores, addr, move |core: Core| {
        let mut builder = Server::builder()
            .core(&core)
            .route_by(Modulo(core.count()), by_key);
        if let Some(tls) = &tls {
            builder = builder
                .tls_config(tls.clone())
                .expect("the interop test certificate is valid");
        }
        builder.add_service(Steered {
            core: core.id().get(),
        })
    })?;
    eprintln!(
        "grpc-compio steer server listening on {} ({cores} cores{})",
        server
            .local_addr()
            .map_or_else(|| format!("[::]:{port}"), |addr| addr.to_string()),
        if flags.bool("use_tls", false) {
            ", TLS"
        } else {
            ""
        }
    );
    server.join()?;
    Ok(())
}

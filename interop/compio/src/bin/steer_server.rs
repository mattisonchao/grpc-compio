//! A steered grpc-compio server for the steering interop
//! (scripts/interop/steer.sh): `grpc.testing.TestService/EmptyCall` on
//! several slots, routed by the `x-route-key` header (key `k` lives on slot
//! `k % slots`), so stock clients can learn the owner from the
//! `compio-owner-slot` hint and steer with `CONNECT slot-K`.
//!
//! interop-steer-server --port=10000 [--slots=4] [--use_tls --test_certs_dir=DIR]
//!
//! Every response says, in its headers, where the call ran and what the
//! client sent:
//!
//! - `x-served-slot`: the slot that ran the handler (the key's owner);
//! - `x-authority`: the call's `:authority`, which a steered client must
//!   keep as the server's real name, never `slot-K`.
//!
//! Other methods answer `UNIMPLEMENTED`.

use std::net::SocketAddr;

use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::MetadataValue;
use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, Slot, SlotId};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{PerSlot, Server};
use grpc_compio::transport::{Identity, ServerTlsConfig};
use grpc_compio::{Request, Response, Status};
use grpc_compio_interop::pb::Empty;
use grpc_compio_interop::{Flags, test_cert};

/// The request header that carries a call's route key.
const KEY_HEADER: &str = "x-route-key";

/// Key `k` lives on slot `k % slots`, so a test knows each key's owner.
#[derive(Clone, Copy)]
struct Modulo(u32);

impl Placement for Modulo {
    fn lookup(&self, key: RouteKey) -> Lookup {
        let slot = key.get() % u64::from(self.0);
        Lookup::Slot(SlotId::new(
            u32::try_from(slot).expect("below the slot count"),
        ))
    }
}

/// Routes by `x-route-key` (a decimal); a call without it runs where it
/// arrives, and a bad key is refused.
fn by_key(req: &RouteRequest<'_>) -> Route {
    let metadata = req.metadata();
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
    slot: u32,
}

impl NamedService for Steered {
    const NAME: &'static str = "grpc.testing.TestService";
}

impl Service for Steered {
    async fn call(&self, call: Call) -> Status {
        if call.path() != "/grpc.testing.TestService/EmptyCall" {
            return Status::unimplemented(format!("{} is not served here", call.path()));
        }
        let slot = self.slot;
        let authority = call.authority().unwrap_or_default().to_owned();
        Grpc::new(ProstCodec::<Empty, Empty>::default())
            .unary(call, move |_request: Request<Empty>| async move {
                let mut response = Response::new(Empty {});
                let metadata = response.metadata_mut();
                metadata.insert("x-served-slot", MetadataValue::from(slot));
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
    let slots: usize = flags.num("slots", 4)?;
    if slots == 0 {
        return Err("--slots must be at least 1".into());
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
    let server = PerSlot::new(slots).serve(addr, move |slot: Slot| {
        let mut builder = Server::builder()
            .slot(&slot)
            .route_by(Modulo(slot.count()), by_key);
        if let Some(tls) = &tls {
            builder = builder
                .tls_config(tls.clone())
                .expect("the interop test certificate is valid");
        }
        builder.add_service(Steered {
            slot: slot.id().get(),
        })
    })?;
    eprintln!(
        "grpc-compio steer server listening on {} ({slots} slots{})",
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

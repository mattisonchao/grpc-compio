//! gRPC for compio-sim's `workload::ClusterSpec`, where compio-sim draws the
//! cluster from the seed and runs the fault workloads.

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

use compio_sim::workload::Member;

use super::serving::serve_on;
use crate::client::{Channel, Endpoint};
use crate::server::Router;
use crate::transport::Error;

/// A `main` for `ClusterSpec::class` that serves gRPC on `port`: at every
/// boot of a member, `make_router` builds the router, which serves on
/// `0.0.0.0:<port>` until the member is killed.
///
/// ```no_run
/// # use grpc_compio::server::{Call, NamedService, Server, Service};
/// # use grpc_compio::Status;
/// # struct Kv;
/// # impl NamedService for Kv { const NAME: &'static str = "kv.Kv"; }
/// # impl Service for Kv { async fn call(&self, _: Call) -> Status { Status::ok("") } }
/// use compio_sim::workload::ClusterSpec;
/// use grpc_compio::rt::sim;
///
/// let cluster = ClusterSpec::new().class(
///     "kv",
///     3..=5,
///     sim::serve(50051, |_member| async { Server::builder().add_service(Kv) }),
/// );
/// ```
///
/// # Panics
///
/// The member's process panics, which fails the simulation, if it can't
/// listen on `port` or its server fails.
pub fn serve<F, Fut>(
    port: u16,
    make_router: F,
) -> impl Fn(Member) -> Pin<Box<dyn Future<Output = ()>>> + 'static
where
    F: Fn(Member) -> Fut + 'static,
    Fut: Future<Output = Router> + 'static,
{
    let make_router = Rc::new(make_router);
    move |member| {
        let make_router = make_router.clone();
        Box::pin(async move {
            let who = member.name().to_owned();
            let router = make_router(member).await;
            serve_on(
                &who,
                port,
                false,
                router,
                std::future::pending(),
                || {},
                || {},
            )
            .await;
        })
    }
}

/// A channel to every host in `peers` on `port`, round-robin, such as
/// `Member::peers()` of a class [`serve`] serves. It connects on its first
/// call. Fails if a name can't make a URI.
pub fn channel_to(peers: &[String], port: u16) -> Result<Channel, Error> {
    let endpoints = peers
        .iter()
        .map(|peer| Endpoint::from_shared(format!("http://{peer}:{port}")))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Channel::balance_list(endpoints))
}

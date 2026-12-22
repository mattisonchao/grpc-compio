//! Serving a router on a simulated machine, shared by cluster nodes and
//! [`serve`](super::serve).

use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};

use crate::server::{Listener, Router};

/// Serves `router` on `0.0.0.0:<port>` until `stop`, with `SO_REUSEPORT`
/// if `reuse_port`. `listening` runs once the listener is bound, `stopped`
/// once the server has returned.
///
/// # Panics
///
/// If it can't listen, or the server fails: the process panics, which
/// fails the simulation, naming `who`.
pub(super) async fn serve_on(
    who: &str,
    port: u16,
    reuse_port: bool,
    router: Router,
    stop: impl Future<Output = ()>,
    listening: impl FnOnce(),
    stopped: impl FnOnce(),
) {
    let any = SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), port);
    let options = router.listener_options().reuse_port(reuse_port);
    let listener = Listener::bind(any, options).await.unwrap_or_else(|error| {
        panic!("grpc-compio sim: {who} can't listen on port {port}: {error}")
    });
    listening();
    let served = router.listener(listener).serve_with_shutdown(stop).await;
    stopped();
    if let Err(error) = served {
        panic!("grpc-compio sim: {who} stopped serving: {error}");
    }
}

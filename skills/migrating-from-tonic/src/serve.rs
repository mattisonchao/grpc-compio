//! Runs a server and a client side by side on one slot, for the examples
//! and their tests.

use std::cell::RefCell;
use std::future::Future;
use std::net::SocketAddr;
use std::rc::Rc;

use grpc_compio::server::{Listener, ListenerOptions, Router};

/// Serves `router` on a free port of 127.0.0.1, runs `client` with the
/// address, and stops the server gracefully once `client` is done.
///
/// tonic code would `tokio::spawn` the server and stop it through a
/// `oneshot` channel. Here the client is the shutdown signal itself, and
/// both run on the current slot.
///
/// # Errors
///
/// If the port can't be bound or the server fails; the client's own
/// errors are in its output.
pub async fn with_server<T, F, Fut>(router: Router, client: F) -> crate::Result<T>
where
    T: 'static,
    F: FnOnce(SocketAddr) -> Fut,
    Fut: Future<Output = T> + 'static,
{
    let listener = Listener::bind("127.0.0.1:0".parse()?, ListenerOptions::new()).await?;
    let addr = listener.local_addr()?;
    let result = Rc::new(RefCell::new(None));
    let slot = Rc::clone(&result);
    let work = client(addr);
    router
        .listener(listener)
        .serve_with_shutdown(async move {
            let value = work.await;
            *slot.borrow_mut() = Some(value);
        })
        .await?;
    let value = result.borrow_mut().take();
    Ok(value.expect("the server stops only once the client is done"))
}

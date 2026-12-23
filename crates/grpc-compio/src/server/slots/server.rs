//! [`SlotServer`]: what a slot needs of a server, whatever it speaks. The
//! slots start it, stop it and bind for it through this alone; an
//! `add_server` closure may return any type that implements it.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use super::{Gate, Shape, Sockets};
use crate::routing::Slot;
use crate::transport::Error;

/// Completes when a server is to stop, with the grace that overrides its
/// own.
pub(in crate::server) type Signal = Pin<Box<dyn Future<Output = Option<Duration>>>>;

/// A server serving, until it has stopped.
pub(in crate::server) type Serving = Pin<Box<dyn Future<Output = Result<(), Error>>>>;

/// A server as an `add_server` closure returns it.
pub(in crate::server) trait SlotServer: 'static {
    /// Checks its settings and joins it to `slot`, as the server that is
    /// `index`th in `add_server` order.
    fn prepare(self: Box<Self>, slot: &Slot, index: usize) -> Result<Box<dyn Prepared>, Error>;
}

/// A server of a slot, ready for its sockets.
pub(in crate::server) trait Prepared {
    /// What it needs bound; `None` if it has its own.
    fn shape(&self) -> Option<Shape>;

    /// How long its calls get to finish once it stops; `None` for as long as
    /// they take.
    fn shutdown_grace(&self) -> Option<Duration>;

    /// Serves on `sockets` once `gate` opens, until `signal`; it returns
    /// once its calls have ended.
    fn serve(self: Box<Self>, sockets: Option<Sockets>, signal: Signal, gate: Gate) -> Serving;
}

/// Any server; what the closures' values become ([`IntoServer`](super::IntoServer)).
pub struct AnyServer(pub(super) Box<dyn SlotServer>);

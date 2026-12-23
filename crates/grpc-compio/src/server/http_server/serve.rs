//! Serving an [`HttpServer`]: on its own, or as a server of a slot. Either
//! way it runs as a [`Router`] whose connections go to its services.

use std::future::Future;

use super::HttpServer;
use crate::routing::Slot;
use crate::server::Router;
use crate::server::slots::{Prepared, SlotServer};
use crate::transport::Error;

impl HttpServer {
    /// Serves on the server's address ([`listen`](Self::listen)) or
    /// listener ([`listener`](Self::listener)), on the caller's compio
    /// runtime, as [`Router::serve`].
    ///
    /// # Errors
    ///
    /// [`Error::Config`] before anything is bound: for a path added twice
    /// or without a leading `/`, `authenticate` set twice, a server without
    /// an address, or outside a compio runtime. [`Error::Bind`] when the
    /// address can't be bound.
    pub async fn serve(self) -> Result<(), Error> {
        self.serve_with_shutdown(std::future::pending()).await
    }

    /// As [`serve`](Self::serve), until `signal` completes: then it stops
    /// accepting and answers no new request, and returns once the requests
    /// in flight have been answered (or the
    /// [`shutdown_grace`](Self::shutdown_grace) has passed).
    pub async fn serve_with_shutdown(self, signal: impl Future<Output = ()>) -> Result<(), Error> {
        self.into_router()?.serve_with_shutdown(signal).await
    }

    /// The router it serves as, once its settings are checked.
    fn into_router(self) -> Result<Router, Error> {
        if let Some(error) = self.error {
            return Err(Error::Config(error));
        }
        if self.config.listen.is_none() && self.config.listener.is_none() {
            return Err(Error::Config(
                "an HttpServer serves on an address (HttpServer::listen) or a listener \
                 (HttpServer::listener): it has neither"
                    .to_owned(),
            ));
        }
        Ok(Router::for_http(
            self.config,
            self.routes,
            self.handler_panics,
        ))
    }
}

impl SlotServer for HttpServer {
    fn prepare(self: Box<Self>, slot: &Slot, index: usize) -> Result<Box<dyn Prepared>, Error> {
        Box::new(self.into_router()?).prepare(slot, index)
    }
}

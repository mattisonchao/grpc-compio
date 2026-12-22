//! What the closures of [`Slots`](super::Slots) may return: a value, a
//! `Result`, or a future of a `Result`.

use std::future::{Future, ready};
use std::pin::Pin;

use super::Mailbox;
use crate::BoxError;
use crate::server::Router;

/// A value on its way.
pub(super) type Making<T> = Pin<Box<dyn Future<Output = Result<T, BoxError>>>>;

/// Tells the kinds of return value apart; never named.
#[derive(Debug)]
pub struct Plain;
/// Tells the kinds of return value apart; never named.
#[derive(Debug)]
pub struct Fallible;
/// Tells the kinds of return value apart; never named.
#[derive(Debug)]
pub struct Async;

/// What an [`add_server`](super::Slots::add_server) closure returns: a
/// [`Router`], a `Result` of one, or a future of such a `Result`.
pub trait IntoServer<Kind> {
    #[doc(hidden)]
    fn into_server(self) -> Pin<Box<dyn Future<Output = Result<Router, BoxError>>>>;
}

impl IntoServer<Plain> for Router {
    fn into_server(self) -> Making<Router> {
        Box::pin(ready(Ok(self)))
    }
}

impl<E: Into<BoxError>> IntoServer<Fallible> for Result<Router, E> {
    fn into_server(self) -> Making<Router> {
        Box::pin(ready(self.map_err(E::into)))
    }
}

impl<F> IntoServer<Async> for F
where
    F: Future<Output = Result<Router, BoxError>> + 'static,
{
    fn into_server(self) -> Making<Router> {
        Box::pin(self)
    }
}

/// What a [`mailbox`](super::Slots::mailbox) closure returns: a
/// [`Mailbox`], a `Result` of one, or a future of such a `Result`.
pub trait IntoMailbox<M, Kind> {
    #[doc(hidden)]
    fn into_mailbox(self) -> Pin<Box<dyn Future<Output = Result<M, BoxError>>>>;
}

impl<M: Mailbox> IntoMailbox<M, Plain> for M {
    fn into_mailbox(self) -> Making<M> {
        Box::pin(ready(Ok(self)))
    }
}

impl<M: Mailbox, E: Into<BoxError>> IntoMailbox<M, Fallible> for Result<M, E> {
    fn into_mailbox(self) -> Making<M> {
        Box::pin(ready(self.map_err(E::into)))
    }
}

impl<M, F> IntoMailbox<M, Async> for F
where
    M: Mailbox,
    F: Future<Output = Result<M, BoxError>> + 'static,
{
    fn into_mailbox(self) -> Making<M> {
        Box::pin(self)
    }
}

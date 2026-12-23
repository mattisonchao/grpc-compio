//! What the closures of [`Slots`](super::Slots) may return: a value, a
//! `Result`, or a future of a `Result`.

use std::future::{Future, ready};

use super::Mailbox;
use super::server::{AnyServer, SlotServer};
use crate::BoxError;

pub(super) use self::sealed::{MakesMailbox, MakesServer, Making};

/// The traits behind [`IntoServer`] and [`IntoMailbox`]: out of reach, so
/// nothing else implements those.
mod sealed {
    use std::future::Future;
    use std::pin::Pin;

    use crate::BoxError;
    use crate::server::slots::server::AnyServer;

    /// A value on its way.
    pub type Making<T> = Pin<Box<dyn Future<Output = Result<T, BoxError>>>>;

    pub trait MakesServer<Kind> {
        fn into_server(self) -> Making<AnyServer>;
    }

    pub trait MakesMailbox<M, Kind> {
        fn into_mailbox(self) -> Making<M>;
    }

    /// Tell the kinds of return value apart.
    #[derive(Debug)]
    pub struct Plain;
    #[derive(Debug)]
    pub struct Fallible;
    #[derive(Debug)]
    pub struct Async;
}
use self::sealed::{Async, Fallible, Plain};

/// What an [`add_server`](super::Slots::add_server) closure returns: a
/// [`Router`](crate::server::Router), a `Result` of one with any error, or a future of
/// `Result<Router, BoxError>`.
///
/// In an async closure `?` takes any error, and the last value is `Ok(..)`;
/// end with `Ok(make().await?)` to pass on a `Result` with an error of its
/// own. A closure that only returns an error names the server it would
/// return: `Err::<Router, _>(..)`.
///
/// Implemented for these alone. `Kind` tells them apart, and is always
/// inferred.
pub trait IntoServer<Kind>: MakesServer<Kind> {}

impl<T: MakesServer<Kind>, Kind> IntoServer<Kind> for T {}

impl<S: SlotServer> MakesServer<Plain> for S {
    fn into_server(self) -> Making<AnyServer> {
        Box::pin(ready(Ok(AnyServer(Box::new(self)))))
    }
}

impl<S: SlotServer, E: Into<BoxError>> MakesServer<Fallible> for Result<S, E> {
    fn into_server(self) -> Making<AnyServer> {
        let made = self.map(|server| AnyServer(Box::new(server)));
        Box::pin(ready(made.map_err(E::into)))
    }
}

impl<S, F> MakesServer<Async> for F
where
    S: SlotServer,
    F: Future<Output = Result<S, BoxError>> + 'static,
{
    fn into_server(self) -> Making<AnyServer> {
        Box::pin(async { Ok(AnyServer(Box::new(self.await?))) })
    }
}

/// What a [`mailbox`](super::Slots::mailbox) closure returns: a
/// [`Mailbox`], a `Result` of one with any error, or a future of
/// `Result<M, BoxError>`.
///
/// Implemented for these alone. `Kind` tells them apart, and is always
/// inferred.
pub trait IntoMailbox<M, Kind>: MakesMailbox<M, Kind> {}

impl<T: MakesMailbox<M, Kind>, M, Kind> IntoMailbox<M, Kind> for T {}

impl<M: Mailbox> MakesMailbox<M, Plain> for M {
    fn into_mailbox(self) -> Making<M> {
        Box::pin(ready(Ok(self)))
    }
}

impl<M: Mailbox, E: Into<BoxError>> MakesMailbox<M, Fallible> for Result<M, E> {
    fn into_mailbox(self) -> Making<M> {
        Box::pin(ready(self.map_err(E::into)))
    }
}

impl<M, F> MakesMailbox<M, Async> for F
where
    M: Mailbox,
    F: Future<Output = Result<M, BoxError>> + 'static,
{
    fn into_mailbox(self) -> Making<M> {
        Box::pin(self)
    }
}

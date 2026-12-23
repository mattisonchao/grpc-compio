//! Following redirects: a call whose server answers that another server
//! owns its key (a [`RemoteTarget`] in an `UNAVAILABLE` status) is opened
//! again at that server, its request sent again, without its caller
//! seeing the redirect.
//!
//! A redirected call never ran (the server that answered read none of its
//! body), so sending it again is always safe. [`Redirecting`] wraps each
//! attempt's stream: it keeps what the call sent until the call can no
//! longer be redirected, reads each response for a redirect, and asks the
//! channel ([`Follow`]) for a stream at the target, on which it sends the
//! request again. The call above sees one stream.

use std::future::Future;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::time::Instant;

use http::{HeaderMap, Request, Uri};

use super::transport::CallStream;
use crate::Status;
use crate::metadata::MetadataMap;
use crate::routing::RemoteTarget;
use crate::routing::remote::TO;

mod stream;

pub(crate) use self::stream::Redirecting;

#[cfg(test)]
mod tests;

/// The `grpc-status` of a redirect: `UNAVAILABLE`.
const REDIRECT_STATUS: &[u8] = b"14";

/// What a channel that follows redirects does with one.
pub(crate) trait Follow {
    /// Opens `call` again where `to` says (or, when that server is out of
    /// reach, wherever the channel can), with `head`, after learning what
    /// `to` says about the call's key. The stream it gives is not wrapped
    /// again: the caller's [`Redirecting`] carries it.
    fn follow(
        &self,
        to: RemoteTarget,
        call: &Rc<RedirectedCall>,
        head: Request<()>,
    ) -> FollowFuture;

    /// A stream on `server` failed before any response came: the server
    /// may be gone, so the channel stops sending keys there.
    fn lost(&self, server: ServerRef);

    /// The most redirects one attempt follows; the next reaches the caller
    /// as the `UNAVAILABLE` it is.
    fn max_redirects(&self) -> u32;
}

/// A server, as the channel that follows redirects names it.
pub(crate) type ServerRef = u32;

/// Opening a redirected call elsewhere: its stream, and the server it is
/// on.
pub(crate) type FollowFuture =
    Pin<Box<dyn Future<Output = Result<(Box<dyn CallStream>, ServerRef), Status>>>>;

/// What every attempt of a call that follows redirects shares: what
/// [`Follow`] needs to open it again elsewhere.
pub(crate) struct RedirectedCall {
    pub(crate) path: Box<str>,
    /// The call's extensions, which each pick sees, and which name its
    /// key.
    pub(crate) extensions: Rc<http::Extensions>,
    /// The call's deadline, which each reopened attempt counts down to.
    pub(crate) deadline: Option<Instant>,
    /// The channel to ask; gone once the channel is.
    pub(crate) follow: Weak<dyn Follow>,
    /// The server the call's first attempt went to, as the channel names
    /// it.
    pub(crate) server: ServerRef,
    /// The most bytes an attempt keeps to send again.
    pub(crate) buffer_limit: usize,
}

/// The target a response's head or trailers redirect to: `None` unless
/// they end the call `UNAVAILABLE` with well-formed redirect trailers.
pub(crate) fn redirect_of(headers: &HeaderMap) -> Option<RemoteTarget> {
    let status = headers.get("grpc-status")?;
    if status.as_bytes() != REDIRECT_STATUS || !headers.contains_key(TO) {
        return None;
    }
    // Rare: copied only for a redirect.
    RemoteTarget::from_metadata(&MetadataMap::from_headers(headers.clone()))
}

/// The head an attempt was opened with, to open it again elsewhere.
pub(crate) struct AttemptHead {
    pub(crate) uri: Uri,
    pub(crate) headers: HeaderMap,
}

impl AttemptHead {
    /// A request head to open the attempt with again.
    pub(crate) fn request(&self) -> Request<()> {
        let mut head = Request::new(());
        *head.method_mut() = http::Method::POST;
        *head.uri_mut() = self.uri.clone();
        *head.headers_mut() = self.headers.clone();
        head
    }
}

/// A connection of a channel that follows redirects: the channel, and the
/// server the connection goes to.
#[derive(Clone)]
pub(crate) struct Following {
    pub(crate) follow: Weak<dyn Follow>,
    pub(crate) server: ServerRef,
}

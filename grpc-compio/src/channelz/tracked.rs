//! A client channel whose calls channelz counts.

use std::fmt;
use std::rc::Rc;

use super::ChannelNode;
use crate::client::{ClientStream, GrpcService};
use crate::{Code, Request, Status};

/// A channel (or any [`GrpcService`]) whose calls a [`ChannelNode`] counts:
/// started, then succeeded or failed as they end. Made by
/// [`Channelz::track`](super::Channelz::track), or [`TrackedChannel::new`]
/// for other services. Make calls on it as on the channel it wraps.
#[derive(Clone)]
pub struct TrackedChannel<S> {
    inner: S,
    node: Rc<ChannelNode>,
}

impl<S: fmt::Debug> fmt::Debug for TrackedChannel<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TrackedChannel")
            .field("inner", &self.inner)
            .field("node", &self.node)
            .finish()
    }
}

impl<S> TrackedChannel<S> {
    /// Counts the calls made on `inner` in `node`.
    pub fn new(node: ChannelNode, inner: S) -> Self {
        TrackedChannel {
            inner,
            node: Rc::new(node),
        }
    }

    /// The channel's channelz node.
    pub fn node(&self) -> &ChannelNode {
        &self.node
    }

    /// The wrapped channel.
    pub fn inner(&self) -> &S {
        &self.inner
    }
}

impl<S: GrpcService> GrpcService for TrackedChannel<S> {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let calls = self.node.calls_rc().clone();
        calls.call_started();
        match self.inner.call(path, request, max_response_size).await {
            Ok(stream) => {
                stream.on_end(move |status| calls.call_ended(status.code() == Code::Ok));
                Ok(stream)
            }
            Err(status) => {
                calls.call_ended(false);
                Err(status)
            }
        }
    }
}

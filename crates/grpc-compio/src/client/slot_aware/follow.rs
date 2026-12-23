//! Following a redirect: learning where its keys live, and opening the
//! call again at its target, or at a seed when the target is out of reach.

use http::uri::Parts;
use http::{Request as HttpRequest, Uri};

use super::open::CallKey;
use super::*;
use crate::Code;
use crate::client::redirect::{Follow, FollowFuture, RedirectedCall, ServerRef};
use crate::routing::RemoteTarget;

impl Shared {
    /// Learns what `to` says about `key` (and its range): returns the
    /// target's server, if the channel can reach it.
    fn learn_redirect(&self, to: &RemoteTarget, key: Option<RouteKey>) -> Option<ServerId> {
        let server =
            self.servers
                .borrow_mut()
                .at(&self.endpoint, to.addr(), self.follow_handle())?;
        let placed = Placed {
            server,
            slot: to.slot(),
        };
        let mut ranges = self.ranges.borrow_mut();
        match (to.range(), key) {
            (Some(range), Some(key)) if !range.contains(key) => ranges.insert_key(key, placed),
            (Some(range), _) => ranges.insert(range, placed),
            (None, Some(key)) => ranges.insert_key(key, placed),
            (None, None) => {}
        }
        Some(server)
    }

    /// `head` for `server`: the `:authority` its calls carry.
    fn head_for(&self, server: ServerId, head: &HttpRequest<()>) -> HttpRequest<()> {
        let mut request = HttpRequest::new(());
        *request.method_mut() = head.method().clone();
        *request.headers_mut() = head.headers().clone();
        let authority = self.servers.borrow().authority(server).cloned();
        let mut parts: Parts = head.uri().clone().into_parts();
        parts.authority = authority.or(parts.authority);
        *request.uri_mut() = Uri::from_parts(parts).unwrap_or_else(|_| head.uri().clone());
        request
    }
}

impl Follow for Shared {
    fn follow(
        &self,
        to: RemoteTarget,
        call: &Rc<RedirectedCall>,
        head: HttpRequest<()>,
    ) -> FollowFuture {
        let key = call.extensions.get::<CallKey>().map(|key| key.0);
        let target = self.learn_redirect(&to, key);
        let candidates: Vec<(ServerId, Option<SlotId>)> = {
            let servers = self.servers.borrow();
            let seeds = servers.seeds_from(self.preferred.get());
            target
                .map(|server| (server, to.slot()))
                .into_iter()
                .chain(
                    seeds
                        .filter(|&seed| Some(seed) != target)
                        .map(|s| (s, None)),
                )
                .collect()
        };
        let shared = self.me.upgrade().expect("a channel's state lives in an Rc");
        let call = call.clone();
        Box::pin(async move {
            for (server, slot) in candidates {
                // The server's steered connection when ready, then its
                // ordinary one.
                let steered = shared.connection(server, slot).map(|(_, channel)| channel);
                let base = shared.servers.borrow().base(server);
                for channel in steered.into_iter().chain([base]) {
                    let head = shared.head_for(server, &head);
                    match channel.open_redirected(&call, head).await {
                        Ok(stream) => return Ok((stream, server)),
                        Err(status) => next_connection(status)?,
                    }
                }
                shared.forget(server);
            }
            Err(Status::unavailable(format!(
                "the call was redirected to {}, and no server took it",
                to.addr()
            )))
        })
    }

    fn max_redirects(&self) -> u32 {
        self.max_redirects.get()
    }

    fn lost(&self, server: ServerRef) {
        self.forget(server);
    }
}

/// After a connection couldn't open a redirected call with `status`: `Ok`
/// to try the next connection when it was out of reach (`UNAVAILABLE`), or
/// the status the call fails with.
pub(super) fn next_connection(status: Status) -> Result<(), Status> {
    tracing::debug!(%status, "a redirect's connection didn't take the call");
    match status.code() {
        Code::Unavailable => Ok(()),
        _ => Err(status),
    }
}

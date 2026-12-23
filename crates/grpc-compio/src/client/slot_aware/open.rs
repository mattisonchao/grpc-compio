//! Opening a call: its key, the server and slot it goes to, and the next
//! server when one can't be reached.

use std::cell::Cell;

use http::uri::Authority;

use super::*;
use crate::Code;
use crate::client::channel::{NoWaitForReady, Unsent};
use crate::client::grpc::FirstRequest;
use crate::client::owner::channel::shut_down;
use crate::routing::{FirstMessage, Route, RouteRequest};

/// A call's key, in its extensions: what a redirect it follows teaches the
/// channel about.
#[derive(Debug, Clone, Copy)]
pub(super) struct CallKey(pub(super) RouteKey);

impl SlotAwareChannel {
    /// The call's key, by the channel's router.
    fn key_of(&self, path: &str, request: &Request<()>) -> Option<RouteKey> {
        let router = self.router.as_ref()?;
        let authority = self
            .shared
            .endpoint
            .authority_value()
            .map(Authority::as_str);
        let asked = RouteRequest::new(authority, path, request.metadata());
        let route = match router(&asked) {
            // A call made with its one message at hand (unary and
            // server-streaming calls) shows it to the router, as a server
            // does.
            Route::ReadMessage => {
                let message = request.extensions().get::<FirstRequest>()?;
                let message = FirstMessage {
                    bytes: &message.0,
                    missing: false,
                };
                router(&asked.with_message(Some(message)))
            }
            route => route,
        };
        match route {
            Route::Key(key) => Some(key),
            // The server rejects, reads or runs it where it arrives.
            _ => None,
        }
    }

    pub(super) async fn open_unobserved(
        &self,
        path: &str,
        mut request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let shared = &self.shared;
        if shared.shut.get() {
            return Err(shut_down());
        }
        let key = self.key_of(path, &request);
        if let Some(key) = key {
            request.extensions_mut().insert(CallKey(key));
        }
        let (first, slot) = shared.place(key);
        let slot = self.slot.or(slot);
        // The key's server, then the seeds.
        let candidates: Vec<ServerId> = {
            let servers = shared.servers.borrow();
            let seeds = servers.seeds_from(shared.preferred.get());
            std::iter::once(first)
                .chain(seeds.filter(|&seed| seed != first))
                .collect()
        };
        let mut unsent = Unsent::new(Status::unavailable("no server"), Some(request));
        for (i, &server) in candidates.iter().enumerate() {
            let last = i + 1 == candidates.len();
            // The key's slot on its own server; a seed hands the call on.
            let slot = if i == 0 { slot } else { self.slot };
            if let Some((slot, channel)) = shared.connection(server, slot) {
                // A steered channel never waits for ready, whatever the call
                // or the service config ask (`Channel::call`): one that
                // broke fails the call at once. Such an error means nothing
                // of the call was sent, and the request comes back as it
                // went, so the ordinary connection takes the call, waiting
                // for ready there if the call asked to. No copy of the
                // request is kept for that.
                match channel.try_resend(path, unsent, max_response_size).await {
                    Ok(stream) => return Ok(self.tapped(stream, key, server, Some(slot))),
                    Err(back) if back.status.code() == Code::Unavailable => {
                        let status = &back.status;
                        tracing::debug!(%slot, %status, "steered connection unavailable");
                        unsent = back;
                    }
                    Err(back) => return Err(back.status),
                }
            }
            let base = shared.servers.borrow().base(server);
            if last {
                if let Some(request) = &mut unsent.request {
                    request.extensions_mut().remove::<NoWaitForReady>();
                }
                let stream = match base.resend(path, unsent, max_response_size).await {
                    Ok(stream) => stream,
                    Err(status) => {
                        if status.code() == Code::Unavailable {
                            shared.forget(server);
                        }
                        return Err(status);
                    }
                };
                shared.reached(server);
                return Ok(self.tapped(stream, key, server, None));
            }
            // Another server is left: this one doesn't wait for a
            // connection that can't be made.
            if let Some(request) = &mut unsent.request {
                request.extensions_mut().insert(NoWaitForReady);
            }
            match base.try_resend(path, unsent, max_response_size).await {
                Ok(stream) => {
                    shared.reached(server);
                    return Ok(self.tapped(stream, key, server, None));
                }
                Err(back) if back.status.code() == Code::Unavailable && back.request.is_some() => {
                    tracing::debug!(server, status = %back.status, "server unavailable; trying the next");
                    shared.forget(server);
                    unsent = back;
                }
                Err(back) => return Err(back.status),
            }
        }
        // coverage: unreachable (there is always one candidate, the last of which returns)
        Err(unsent.status)
    }

    /// `stream`, hearing the hints its response gives for `key`.
    fn tapped(
        &self,
        stream: ClientStream,
        key: Option<RouteKey>,
        server: ServerId,
        steered: Option<SlotId>,
    ) -> ClientStream {
        if let Some(key) = key {
            stream.add_tap(Box::new(HintTap {
                key,
                server,
                steered,
                heard: self.shared.heard.clone(),
                headers_seen: Cell::new(false),
            }));
        }
        stream
    }
}

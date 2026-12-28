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
        let mut candidates: Vec<ServerId> = {
            let servers = shared.servers.borrow();
            let seeds = servers.seeds_from(shared.preferred.get());
            std::iter::once(first)
                .chain(seeds.filter(|&seed| seed != first))
                .collect()
        };
        let last = candidates
            .pop()
            .expect("the seeds hold the endpoint's server");
        // Whether `request` carries the channel's call credentials already.
        let mut credentialed = false;
        for (i, server) in candidates.into_iter().enumerate() {
            // The key's slot on its own server; a seed hands the call on.
            let slot = if i == 0 { slot } else { self.slot };
            match self
                .try_server(path, request, credentialed, server, slot, max_response_size)
                .await
            {
                Ok((stream, steered)) => return Ok(self.tapped(stream, key, server, steered)),
                Err(back) => {
                    tracing::debug!(server, status = %back.status, "server unavailable; trying the next");
                    (request, credentialed) = next_server(back)?;
                    shared.forget(server);
                }
            }
        }
        let slot = if first == last { slot } else { self.slot };
        let fallback = match self
            .try_steered(path, request, credentialed, last, slot, max_response_size)
            .await
        {
            Ok((stream, steered)) => return Ok(self.tapped(stream, key, last, Some(steered))),
            Err(back) => back,
        };
        // The last server waits for a ready connection if the call asks.
        let (mut request, credentialed) = next_server(fallback)?;
        request.extensions_mut().remove::<NoWaitForReady>();
        let mut unsent = Unsent::new(Status::unavailable("no server"), Some(request));
        unsent.credentialed = credentialed;
        let base = shared.servers.borrow().base(last);
        let stream = base
            .resend(path, unsent, max_response_size)
            .await
            .inspect_err(|status| shared.forget_if_unreachable(last, status))?;
        shared.reached(last);
        Ok(self.tapped(stream, key, last, None))
    }

    /// Sends the call to `server`, on its connection steered to `slot` if
    /// one is ready, else on its ordinary one, without waiting for a ready
    /// connection; one that can't take it hands the request back.
    async fn try_server(
        &self,
        path: &str,
        request: Request<()>,
        credentialed: bool,
        server: ServerId,
        slot: Option<SlotId>,
        max_response_size: usize,
    ) -> Result<(ClientStream, Option<SlotId>), Unsent> {
        let (mut request, credentialed) = match self
            .try_steered(path, request, credentialed, server, slot, max_response_size)
            .await
        {
            Ok((stream, steered)) => return Ok((stream, Some(steered))),
            Err(back) => next_server(back).map_err(|status| Unsent::new(status, None))?,
        };
        request.extensions_mut().insert(NoWaitForReady);
        let base = self.shared.servers.borrow().base(server);
        let stream = base
            .try_resend(path, request, credentialed, max_response_size)
            .await?;
        self.shared.reached(server);
        Ok((stream, None))
    }

    /// Sends the call on `server`'s connection steered to `slot`, when one
    /// is ready; hands the request back otherwise, or when that connection
    /// can't take it.
    ///
    /// A steered channel never waits for ready, whatever the call or the
    /// service config ask (`Channel::call`): one that broke fails the call
    /// at once. Such an error means nothing of the call was sent, and the
    /// request comes back as it went, so the ordinary connection takes the
    /// call, waiting for ready there if the call asked to. No copy of the
    /// request is kept for that.
    async fn try_steered(
        &self,
        path: &str,
        request: Request<()>,
        credentialed: bool,
        server: ServerId,
        slot: Option<SlotId>,
        max_response_size: usize,
    ) -> Result<(ClientStream, SlotId), Unsent> {
        let Some((slot, channel)) = self.shared.connection(server, slot) else {
            let mut back = Unsent::new(Status::unavailable("no steered connection"), Some(request));
            back.credentialed = credentialed;
            return Err(back);
        };
        let stream = channel
            .try_resend(path, request, credentialed, max_response_size)
            .await
            .inspect_err(|back| {
                let status = &back.status;
                tracing::debug!(%slot, %status, "steered connection unavailable");
            })?;
        Ok((stream, slot))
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

/// What a server that couldn't take the call handed back: the request and
/// whether it carries the channel's call credentials, for the next server;
/// or the status the call fails with, when the server answered otherwise
/// than `UNAVAILABLE` or the request was lost.
pub(super) fn next_server(back: Unsent) -> Result<(Request<()>, bool), Status> {
    match back.request {
        Some(request) if back.status.code() == Code::Unavailable => {
            Ok((request, back.credentialed))
        }
        _ => Err(back.status),
    }
}

impl SlotAwareChannel {
    /// Opens a call past the interceptors.
    async fn open(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        self.observers
            .open(request, |request| {
                self.open_unobserved(path, request, max_response_size)
            })
            .await
    }
}

impl CallTarget for SlotAwareChannel {
    fn open<'a>(
        &'a self,
        path: &'a str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Pin<Box<dyn Future<Output = Result<ClientStream, Status>> + 'a>> {
        Box::pin(SlotAwareChannel::open(
            self,
            path,
            request,
            max_response_size,
        ))
    }
}

impl GrpcService for SlotAwareChannel {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let deadline = |request: &Request<()>| self.shared.deadline_of(request);
        self.observers
            .call(path, request, deadline, |request| {
                self.call_interceptors(path, request, max_response_size)
            })
            .await
    }
}

impl SlotAwareChannel {
    /// Runs a call through the interceptors, then opens it.
    async fn call_interceptors(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        // The endpoint's limits cover every call, whichever connection
        // takes it.
        let place = self
            .shared
            .limits
            .admit_if_any(|| self.shared.deadline_of(&request))
            .await?;
        let stream = match self.interceptors.get() {
            None => self.open(path, request, max_response_size).await,
            Some(interceptors) => {
                ClientNext::new(interceptors, self, max_response_size)
                    .run(path, request)
                    .await
            }
        }?;
        crate::client::limit::hold(&stream, place);
        Ok(stream)
    }
}

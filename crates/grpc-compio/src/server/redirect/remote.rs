//! Calls whose key another server owns ([`Lookup::Remote`]): redirected to
//! it, or, with [`Server::remote_calls`](crate::server::Server::remote_calls),
//! forwarded there.

use super::*;

/// What a server does with calls whose key another server owns, and, when
/// it forwards them, the channels it forwards them on.
#[derive(Clone, Default)]
pub(crate) struct Remote {
    #[cfg(feature = "client")]
    mode: Option<crate::server::RemoteCalls>,
    #[cfg(feature = "client")]
    endpoint: Option<Rc<crate::server::forward::EndpointFn>>,
    /// This server's forwarding channels on its slot.
    #[cfg(feature = "client")]
    pool: Rc<crate::server::forward::Pool>,
}

/// A call to forward, and where to.
#[cfg_attr(not(feature = "client"), allow(dead_code))]
pub(crate) struct Forward {
    pub(crate) target: RemoteTarget,
    remote: Remote,
}

#[cfg(feature = "client")]
impl SlotRouting {
    /// `Server::remote_calls`.
    pub(crate) fn set_remote_calls(&mut self, mode: crate::server::RemoteCalls) {
        self.remote.mode = Some(mode);
    }

    /// `Server::forward_endpoint`.
    pub(crate) fn set_forward_endpoint(&mut self, make: Rc<crate::server::forward::EndpointFn>) {
        self.remote.endpoint = Some(make);
    }
}

impl SlotRouting {
    /// Whether the call with request `headers` whose key `target` owns is
    /// forwarded there; `Err` with the redirect to answer it with if not.
    fn forwards(&self, target: RemoteTarget, headers: &HeaderMap) -> Result<Forward, Status> {
        #[cfg(feature = "client")]
        if let Some(mode) = self.remote.mode
            && mode.forwards(headers)
        {
            if !crate::server::forward::was_forwarded(headers) {
                return Ok(Forward {
                    target,
                    remote: self.remote.clone(),
                });
            }
            // Never forwarded twice: the redirect goes back to the server
            // that forwarded it, and from there to the client, unchanged.
            if Warned::first(&self.warned.forwarded) {
                // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
                tracing::warn!(
                    target = %target.addr(),
                    "a forwarded call's key is served by another server again: \
                     redirected, not forwarded twice"
                );
            }
            let redirect = target.to_status();
            let message = format!(
                "the call was forwarded here, and its key is served by {}: redirected",
                target.addr()
            );
            return Err(Status::with_metadata(
                redirect.code(),
                message,
                redirect.metadata().clone(),
            ));
        }
        Err(redirect(&target, headers))
    }

    /// The route of a new call, with `head`, whose key `target` owns.
    pub(super) fn route_remote(&self, target: RemoteTarget, head: &Parts) -> Routed {
        match self.forwards(target, &head.headers) {
            Ok(forward) => Routed::Forward(forward),
            Err(status) => Routed::Reject(status),
        }
    }

    /// What becomes of a handed call whose key `target` owns.
    pub(super) fn arrive_remote(&self, mut parcel: Parcel, target: RemoteTarget) -> Arrival {
        let Some(moving) = parcel.0.as_ref() else {
            return Arrival::Gone; // coverage: unreachable (the caller checked the parcel)
        };
        match self.forwards(target, &moving.head.headers) {
            Ok(forward) => match parcel.0.take() {
                Some(moving) => Arrival::Forward(moving, forward),
                None => Arrival::Gone, // coverage: unreachable (the parcel was there just above)
            },
            Err(status) => {
                parcel.refuse(status);
                Arrival::Gone
            }
        }
    }
}

impl Forward {
    /// Forwards the call with `head` and `stream` to the target, and relays
    /// it until it ends; see [`forward`](crate::server::forward::forward).
    #[cfg_attr(not(feature = "client"), allow(unused_variables))]
    pub(crate) async fn run<S: ServerStream>(
        self,
        head: Parts,
        stream: S,
        content_type: &HeaderValue,
        deadline: Option<Instant>,
        stop: crate::server::shutdown::Watch,
    ) {
        #[cfg(feature = "client")]
        {
            let remote = self.remote;
            let endpoint = remote.endpoint.as_deref();
            crate::server::forward::forward(
                &remote.pool,
                endpoint,
                head,
                stream,
                content_type,
                deadline,
                self.target,
                stop,
            )
            .await;
        }
        // coverage: unreachable (only a server with the client feature forwards)
        #[cfg(not(feature = "client"))]
        {
            let mut stream = stream;
            refuse(&mut stream, content_type, &self.target.to_status());
        }
    }
}

/// The answer to a call, with request `headers`, whose key the server at
/// `target` owns: a redirect there. The call never runs here.
///
/// A client that doesn't follow redirects ([`follows_redirects`]) sees an
/// ordinary `UNAVAILABLE`, and its retry policy decides, unless the server
/// forwards such calls ([`Server::remote_calls`](crate::server::Server::remote_calls)).
fn redirect(target: &RemoteTarget, headers: &HeaderMap) -> Status {
    let _follows = follows_redirects(headers);
    target.to_status()
}

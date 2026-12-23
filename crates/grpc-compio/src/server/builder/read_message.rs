use super::*;
use crate::codec::CompressionEncoding;
use crate::server::load::{Buffered, Running};
use crate::server::redirect::{
    Arrival, Parcel, ReadAhead, ReadBudget, ReadCheck, Unread, read_first,
};

/// What a read for the router holds on its slot until the call goes where
/// it runs: its bytes on the memory budget, and its place among the slot's
/// running calls (`LoadShed::concurrency_limit`), as the call it starts
/// will take. Dropped then, as the call's own counts take over.
pub(in crate::server) struct ReadHold {
    _buffered: Option<Buffered>,
    _running: Option<Running>,
}

/// Why a call's first message wasn't read for its router.
pub(in crate::server) enum NotRead {
    /// The call is refused with this status, before or while reading.
    Refused(Status),
    /// The client reset the call, or the server's shutdown cut it.
    Gone,
}

impl SlotRoutes {
    /// Reads the first request message of the call with `head` on `stream`,
    /// for the router (`Route::ReadMessage`): only once the authorization
    /// policy lets the call through and its encoding is one its service
    /// accepts, checked against the service's size limit and the slot's
    /// memory budget, within `deadline`. `None` when the path has no
    /// service: the call runs where it is, and is answered `Unimplemented`.
    pub(in crate::server) async fn read_message<S: ServerStream>(
        &self,
        head: &http::request::Parts,
        stream: &mut S,
        deadline: Option<Instant>,
    ) -> Result<Option<(ReadAhead, ReadHold)>, NotRead> {
        let path = head.uri.path();
        let Some(service) = self.route(authority_of(head), path) else {
            return Ok(None);
        };
        // The policy comes before the message: a refused call makes the
        // server read nothing.
        self.authz.check(head).map_err(NotRead::Refused)?;
        let settings = service.request_settings();
        let encoding =
            CompressionEncoding::from_encoding_header(&head.headers, settings.accepted())
                .map_err(NotRead::Refused)?;
        let peer = head.extensions.get::<ConnectInfo>().and_then(|i| i.remote);
        // A read that waits counts as a running call: with no deadline, it
        // would otherwise wait outside the slot's concurrency limit.
        let running = match self.load.run() {
            Ok(running) => running,
            Err(status) => {
                // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
                tracing::debug!(peer = peer.map(tracing::field::display), "call shed");
                self.observer.overload(OverloadEvent::CallShed { peer });
                return Err(NotRead::Refused(status));
            }
        };
        let budget = match self.load.buffer() {
            Ok(held) => held.map(|held| ReadBudget {
                held,
                observer: self.observer.clone(),
                peer,
            }),
            Err(status) => {
                // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
                tracing::debug!(
                    peer = peer.map(tracing::field::display),
                    "call shed past the memory budget"
                );
                let event = OverloadEvent::CallOverMemoryBudget { peer };
                self.observer.overload(event);
                return Err(NotRead::Refused(status));
            }
        };
        let check = ReadCheck {
            max_len: settings.max_len(),
            encoding,
        };
        // The call's deadline ends the wait; without one, the server's
        // handshake timeout does, so a client that never sends gives its
        // place back.
        let wait = match deadline {
            Some(at) => (at, Status::deadline_exceeded("deadline exceeded")),
            None => (
                crate::util::later(rt::now(), self.read_wait),
                Status::cancelled("no request message within the server's handshake timeout"),
            ),
        };
        let stop = self.stop.watch();
        let (mut ahead, buffered) = read_first(stream, check, wait, &stop, budget)
            .await
            .map_err(|unread| match unread {
                Unread::Fail(status) => NotRead::Refused(status),
                Unread::Gone => NotRead::Gone,
            })?;
        // The policy let it through above: it isn't checked again when the
        // call starts.
        ahead.authorized = true;
        let held = ReadHold {
            _buffered: buffered,
            _running: running,
        };
        Ok(Some((ahead, held)))
    }

    /// Reads the first request message of a call that crossed a bridge to
    /// this slot, for this server's router, as
    /// [`read_message`](Self::read_message) does, and routes the call
    /// again with it.
    pub(in crate::server) async fn read_handed(&self, mut parcel: Parcel) -> Arrival {
        let Some(moving) = parcel.moving_mut() else {
            return Arrival::Gone; // coverage: unreachable (the router saw the parcel)
        };
        let read = self
            .read_message(&moving.head, &mut moving.stream, moving.deadline)
            .await;
        match read {
            Ok(Some((ahead, held))) => {
                parcel.prime(ahead);
                // What was read stays on this slot's budget until the call
                // is placed.
                let arrival = match self.slot.arrive_read(parcel) {
                    Arrival::Resolve(parcel, resolve) => {
                        self.slot.receive_resolved(parcel, resolve).await
                    }
                    arrival => arrival,
                };
                drop(held);
                arrival
            }
            Ok(None) => self.slot.run_unrouted(parcel),
            Err(NotRead::Refused(status)) => {
                parcel.refuse_with(status);
                Arrival::Gone
            }
            Err(NotRead::Gone) => {
                parcel.drop_unanswered();
                Arrival::Gone
            }
        }
    }
}

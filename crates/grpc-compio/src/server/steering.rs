//! CONNECT steering on the server's connections: a client opens a TCP
//! connection with `CONNECT slot-K`, before TLS and HTTP/2, and the server
//! serves it on slot `K` (see the slot-routing wire spec).
//!
//! The accepting slot reads the connection's first bytes with the
//! [`Steering`] parser. A connection that doesn't start with `CONNECT ` is
//! served here, its bytes untouched in the socket's read buffer. A steering
//! request for this slot, or for a slot out of range, is answered and served
//! here. One for another slot is answered here; then, with nothing left in
//! flight on the socket, the socket leaves compio and goes to slot `K`
//! through its inbox, with whatever the client sent after the head, and
//! slot `K` serves it as if it had accepted it.
//!
//! Only TCP connections are steered: Unix sockets, in-process connections,
//! the application's own streams and HTTP/3 are served where they arrive.
//!
//! The same hand-over runs on compio-sim, which moves a simulated socket
//! between the slots of its process as compio moves a real one.

use std::io;
use std::rc::Rc;

use bytes::Bytes;
use tokio::io::AsyncWriteExt;

use super::conn::Conn;
use super::incoming::Accepted;
use super::lanes::{Key, Receivers};
use super::linger;
use super::shutdown::Watch;
use crate::routing::steer::{Decision, READ_DEADLINE, Steering, accepted_reply};
use crate::routing::{Lane, Slot, SlotId};
use crate::rt;

/// Where a steered connection is served.
pub(super) enum Steered {
    /// Here, steered to this slot (`Some`) or not steered (`None`).
    Here(Conn, Option<SlotId>),
    /// Elsewhere: handed to another slot, or closed.
    Gone,
}

/// Reads the first bytes of `stream`, accepted on `slot` by its server on
/// `lane`, and serves it by what they ask for. Gives up, closing it, when
/// `goaway` fires first.
pub(super) async fn steer(
    mut stream: rt::TcpStream,
    slot: &Slot,
    lane: Lane,
    goaway: &Watch,
) -> Steered {
    let mut looks = 0;
    let decided = goaway.until(rt::timeout(READ_DEADLINE, decide(&mut stream, &mut looks)));
    let decision = match decided.await {
        Some(Ok(Ok(decision))) => decision,
        Some(Ok(Err(error))) => {
            tracing::debug!(%error, "connection closed before it was steered");
            return Steered::Gone;
        }
        Some(Err(_)) => {
            tracing::debug!("connection closed: no complete CONNECT head in time");
            return Steered::Gone;
        }
        None => {
            tracing::debug!(reason = "the server is shutting down", "connection closed");
            return Steered::Gone;
        }
    };
    let me = slot.id();
    match decision {
        Decision::NeedMore => unreachable!("decide reads until it decides"), // coverage: unreachable (`decide` reads until it decides)
        Decision::Plain { bytes } => Steered::Here(unread(stream, bytes), None),
        Decision::Refuse { reply, why } => {
            tracing::debug!(why, "CONNECT refused");
            let _ = rt::timeout(READ_DEADLINE, stream.write_all(reply)).await;
            let (io, closing) = linger::Shared::new(stream);
            drop(io);
            linger::close(closing).await;
            Steered::Gone
        }
        Decision::Steer { slot: wanted, rest } => {
            let to = SlotId::new(wanted);
            let serving = if wanted < slot.count() { to } else { me };
            // coverage: unreachable (race: the client resets while the CONNECT reply is written)
            if let Err(error) = reply(&mut stream, serving).await {
                tracing::debug!(%error, "connection closed while answering CONNECT");
                return Steered::Gone;
            }
            if serving != to {
                tracing::debug!(
                    slot = wanted,
                    slots = slot.count(),
                    "CONNECT to a slot this server can't steer to: served here"
                );
                return Steered::Here(unread(stream, rest), None);
            }
            if serving == me {
                tracing::debug!(slot = wanted, "connection steered to this slot");
                return Steered::Here(unread(stream, rest), Some(me));
            }
            tracing::debug!(slot = wanted, "connection steered to another slot");
            hand_over(stream, rest, slot, lane, to).await;
            Steered::Gone
        }
    }
}

/// Reads until the parser decides, counting its `looks`. Each look takes
/// what the socket has buffered, so an ordinary connection costs its first read, which HTTP/2
/// or TLS then reads as if it were never looked at.
async fn decide(stream: &mut rt::TcpStream, looks: &mut u32) -> io::Result<Decision> {
    let mut steering = Steering::new();
    loop {
        *looks += 1;
        let looked = std::future::poll_fn(|cx| {
            stream.poll_look(cx, |buffered| match buffered {
                [] => (0, None),
                buffered => {
                    let (taken, decision) = steering.look(buffered);
                    (taken, Some(decision))
                }
            })
        })
        .await?;
        match looked {
            None => return Err(io::ErrorKind::UnexpectedEof.into()),
            Some(Decision::NeedMore) => {}
            Some(decision) => return Ok(decision),
        }
    }
}

/// The connection to serve here: `stream`, with `bytes` read from it
/// already served first.
fn unread(mut stream: rt::TcpStream, bytes: Bytes) -> Conn {
    stream.unread(bytes);
    Conn::Tcp(stream)
}

/// Answers an accepted CONNECT: `serving` serves the connection.
async fn reply(stream: &mut rt::TcpStream, serving: SlotId) -> io::Result<()> {
    let reply = accepted_reply(serving.get());
    let written = async {
        stream.write_all(&reply).await?;
        stream.flush().await
    };
    rt::timeout(READ_DEADLINE, written)
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))? // coverage: unreachable (the reply is a few bytes; it can't fill the socket buffer and time out)
}

/// Sends `stream`, answered and with nothing in flight, to slot `to`'s
/// server on `lane`, with `rest`, what the client sent after the CONNECT
/// head. If `to` takes no more work, the socket is closed.
async fn hand_over(stream: rt::TcpStream, rest: Bytes, slot: &Slot, lane: Lane, to: SlotId) {
    let tx_zerocopy = stream.tx_zerocopy();
    let socket = match stream.into_std().await {
        Ok(socket) => socket,
        // coverage: unreachable (os: the OS fails to move a socket between slots)
        Err(error) => {
            tracing::debug!(%error, "connection closed: its socket could not be moved");
            return;
        }
    };
    let group = slot.slot_group();
    let id = group.id();
    let moving = Moving {
        socket,
        rest,
        tx_zerocopy,
        lane,
        alone: group.single_lane(),
    };
    if group
        .handle(to)
        .send(move || arrive(id, to, moving))
        .is_err()
    {
        // The job, and the socket in it, are dropped: closed.
        tracing::debug!(slot = %to, "connection closed: the slot takes no more work");
    }
}

/// A connection on its way to another slot, out of the runtime so that it
/// can cross threads.
struct Moving {
    socket: std::net::TcpStream,
    rest: Bytes,
    /// The connection's zero-copy threshold, which it keeps on its new slot.
    tx_zerocopy: Option<usize>,
    /// The lane it arrived on: the receiving slot's server on that lane
    /// serves it.
    lane: Lane,
    /// No slot of the group had had several servers when it left (see
    /// [`Receivers::pick`]).
    alone: bool,
}

/// Takes the connections steered to one slot on one lane.
type Receiver = Rc<dyn Fn(Accepted)>;

thread_local! {
    /// The servers on this thread that take steered connections, by group,
    /// slot and lane.
    static RECEIVERS: Receivers<Receiver> = Receivers::new();
}

/// Runs on slot `slot`: gives the connection to the slot's server on the
/// lane it arrived on (see [`Receivers::pick`]), or closes it.
fn arrive(group: usize, slot: SlotId, moving: Moving) {
    let picked = RECEIVERS.with(|r| {
        r.pick(
            (group, slot),
            moving.lane,
            moving.alone,
            "a steered connection",
        )
    });
    let Some(receiver) = picked else {
        // Dropped with `moving`, the socket closes.
        return;
    };
    match rt::TcpStream::from_std_with(moving.socket, moving.tx_zerocopy) {
        Ok(mut stream) => {
            stream.unread(moving.rest);
            receiver(Accepted::from(stream));
        }
        Err(error) => tracing::debug!(%error, "steered connection closed"), // coverage: unreachable (race: a steered connection closes during its hand-off)
    }
}

/// Starts taking the connections steered to `slot` on `lane`, until the
/// returned value is dropped.
pub(super) fn serve(slot: &Slot, lane: Lane, receiver: impl Fn(Accepted) + 'static) -> Serving {
    let key = (slot.slot_group().id(), slot.id());
    let receiver: Receiver = Rc::new(receiver);
    RECEIVERS.with(|r| r.insert(key, lane, receiver.clone()));
    Serving {
        _slot: slot.clone(),
        key,
        lane,
        receiver,
    }
}

/// A server taking steered connections for its slot, until dropped.
pub(super) struct Serving {
    /// Keeps the group, and so its id, alive while registered.
    _slot: Slot,
    key: Key,
    lane: Lane,
    receiver: Receiver,
}

impl Drop for Serving {
    fn drop(&mut self) {
        let _ = RECEIVERS.try_with(|r| {
            r.remove(self.key, self.lane, |current| {
                Rc::ptr_eq(current, &self.receiver)
            });
        });
    }
}

#[cfg(test)]
mod tests;

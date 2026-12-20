//! CONNECT steering on the server's connections: a client opens a TCP
//! connection with `CONNECT core-K`, before TLS and HTTP/2, and the server
//! serves it on core `K` (see the core-routing wire spec).
//!
//! The accepting core reads the connection's first bytes with the
//! [`Steering`] parser. A connection that doesn't start with `CONNECT ` is
//! served here, its bytes untouched in the socket's read buffer. A steering
//! request for this core, or for a core out of range, is answered and served
//! here. One for another core is answered here; then, with nothing left in
//! flight on the socket, the socket leaves compio and goes to core `K`
//! through its inbox, with whatever the client sent after the head, and
//! core `K` serves it as if it had accepted it.
//!
//! Only TCP connections are steered: Unix sockets, in-process connections,
//! the application's own streams and HTTP/3 are served where they arrive.
//!
//! The same hand-over runs on compio-sim, which moves a simulated socket
//! between the cores of its process as compio moves a real one.

use std::cell::RefCell;
use std::collections::HashMap;
use std::io;
use std::rc::Rc;

use bytes::Bytes;
use tokio::io::AsyncWriteExt;

use super::conn::Conn;
use super::incoming::Accepted;
use super::linger;
use super::shutdown::Watch;
use crate::routing::steer::{Decision, READ_DEADLINE, Steering, accepted_reply};
use crate::routing::{Core, CoreId};
use crate::rt;

/// Where a steered connection is served.
pub(super) enum Steered {
    /// Here, steered to this core (`Some`) or not steered (`None`).
    Here(Conn, Option<CoreId>),
    /// Elsewhere: handed to another core, or closed.
    Gone,
}

/// Reads the first bytes of `stream`, accepted on `core`, and serves it by
/// what they ask for. Gives up, closing it, when `goaway` fires first.
pub(super) async fn steer(mut stream: rt::TcpStream, core: &Core, goaway: &Watch) -> Steered {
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
    let me = core.id();
    match decision {
        Decision::NeedMore => unreachable!("decide reads until it decides"),
        Decision::Plain { bytes } => Steered::Here(unread(stream, bytes), None),
        Decision::Refuse { reply, why } => {
            tracing::debug!(why, "CONNECT refused");
            let _ = rt::timeout(READ_DEADLINE, stream.write_all(reply)).await;
            let (io, closing) = linger::Shared::new(stream);
            drop(io);
            linger::close(closing).await;
            Steered::Gone
        }
        Decision::Steer { core: wanted, rest } => {
            let to = CoreId::new(wanted);
            let serving = if wanted < core.count() { to } else { me };
            if let Err(error) = reply(&mut stream, serving).await {
                tracing::debug!(%error, "connection closed while answering CONNECT");
                return Steered::Gone;
            }
            if serving != to {
                tracing::debug!(
                    core = wanted,
                    cores = core.count(),
                    "CONNECT to a core this server can't steer to: served here"
                );
                return Steered::Here(unread(stream, rest), None);
            }
            if serving == me {
                tracing::debug!(core = wanted, "connection steered to this core");
                return Steered::Here(unread(stream, rest), Some(me));
            }
            tracing::debug!(core = wanted, "connection steered to another core");
            hand_over(stream, rest, core, to).await;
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
async fn reply(stream: &mut rt::TcpStream, serving: CoreId) -> io::Result<()> {
    let reply = accepted_reply(serving.get());
    let written = async {
        stream.write_all(&reply).await?;
        stream.flush().await
    };
    rt::timeout(READ_DEADLINE, written)
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}

/// Sends `stream`, answered and with nothing in flight, to core `to`, with
/// `rest`, what the client sent after the CONNECT head. If `to` takes no
/// more work, the socket is closed.
async fn hand_over(stream: rt::TcpStream, rest: Bytes, core: &Core, to: CoreId) {
    let tx_zerocopy = stream.tx_zerocopy();
    let socket = match stream.into_std().await {
        Ok(socket) => socket,
        Err(error) => {
            tracing::debug!(%error, "connection closed: its socket could not be moved");
            return;
        }
    };
    let group = core.core_group();
    let id = group.id();
    let moving = Moving {
        socket,
        rest,
        tx_zerocopy,
    };
    if group
        .handle(to)
        .send(move || arrive(id, to, moving))
        .is_err()
    {
        // The job, and the socket in it, are dropped: closed.
        tracing::debug!(core = %to, "connection closed: the core takes no more work");
    }
}

/// A connection on its way to another core, out of the runtime so that it
/// can cross threads.
struct Moving {
    socket: std::net::TcpStream,
    rest: Bytes,
    /// The connection's zero-copy threshold, which it keeps on its new core.
    tx_zerocopy: Option<usize>,
}

/// Takes the connections steered to one core.
type Receiver = Rc<dyn Fn(Accepted)>;

thread_local! {
    /// The servers on this thread that take steered connections, by group
    /// and core.
    static RECEIVERS: RefCell<HashMap<(usize, CoreId), Receiver>> =
        RefCell::new(HashMap::new());
}

/// Runs on core `core`: gives the connection to the server there.
fn arrive(group: usize, core: CoreId, moving: Moving) {
    let Some(receiver) = RECEIVERS.with(|r| r.borrow().get(&(group, core)).cloned()) else {
        tracing::debug!(%core, "steered connection closed: no server serves the core");
        return;
    };
    match rt::TcpStream::from_std_with(moving.socket, moving.tx_zerocopy) {
        Ok(mut stream) => {
            stream.unread(moving.rest);
            receiver(Accepted::from(stream));
        }
        Err(error) => tracing::debug!(%error, "steered connection closed"),
    }
}

/// Starts taking the connections steered to `core`, until the returned
/// value is dropped.
pub(super) fn serve(core: &Core, receiver: impl Fn(Accepted) + 'static) -> Serving {
    let key = (core.core_group().id(), core.id());
    let receiver: Receiver = Rc::new(receiver);
    RECEIVERS.with(|r| r.borrow_mut().insert(key, receiver.clone()));
    Serving {
        _core: core.clone(),
        key,
        receiver,
    }
}

/// A server taking steered connections for its core, until dropped.
pub(super) struct Serving {
    /// Keeps the group, and so its id, alive while registered.
    _core: Core,
    key: (usize, CoreId),
    receiver: Receiver,
}

impl Drop for Serving {
    fn drop(&mut self) {
        let _ = RECEIVERS.try_with(|r| {
            let mut r = r.borrow_mut();
            if r.get(&self.key)
                .is_some_and(|current| Rc::ptr_eq(current, &self.receiver))
            {
                r.remove(&self.key);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncReadExt;

    use super::*;

    /// An ordinary HTTP/2 (or TLS) connection costs one look, which copies
    /// nothing: its bytes stay in the socket's buffer, and HTTP/2 reads
    /// them as if they were never looked at.
    #[test]
    fn a_plain_connection_costs_one_look_and_no_copy() {
        rt::test(|| async {
            let any = "127.0.0.1:0".parse().expect("an address");
            let listener = rt::TcpListener::bind(any).await.expect("bound");
            let addr = listener.local_addr().expect("an address");
            for first in [
                &b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"[..],
                b"\x16\x03\x01\x00\x05hello",
            ] {
                let mut client = rt::TcpStream::connect(addr).await.expect("connected");
                client.write_all(first).await.expect("written");
                client.flush().await.expect("flushed");
                let (mut server, _) = listener.accept().await.expect("accepted");
                let mut looks = 0;
                let decision = decide(&mut server, &mut looks).await.expect("decided");
                assert_eq!(looks, 1);
                let nothing = Bytes::new();
                assert_eq!(decision, Decision::Plain { bytes: nothing });
                let mut read = vec![0; first.len()];
                server.read_exact(&mut read).await.expect("read");
                assert_eq!(read, first);
            }
        });
    }

    /// A client that closes before sending anything is not served.
    #[test]
    fn a_connection_closed_before_its_first_byte_is_gone() {
        rt::test(|| async {
            let any = "127.0.0.1:0".parse().expect("an address");
            let listener = rt::TcpListener::bind(any).await.expect("bound");
            let addr = listener.local_addr().expect("an address");
            let client = rt::TcpStream::connect(addr).await.expect("connected");
            let (server, _) = listener.accept().await.expect("accepted");
            drop(client);
            let core = Core::group(2).next().expect("a core");
            let shutdown = super::super::shutdown::Shutdown::default();
            let steered = steer(server, &core, &shutdown.watch()).await;
            assert!(matches!(steered, Steered::Gone));
        });
    }

    /// A server that stops taking steered connections unregisters only its
    /// own receiver, not one registered after it.
    #[test]
    fn a_replaced_receiver_stays_registered() {
        let core = Core::group(1).next().expect("a core");
        let key = (core.core_group().id(), core.id());
        let registered = || RECEIVERS.with(|r| r.borrow().contains_key(&key));
        let first = serve(&core, |_| {});
        let second = serve(&core, |_| {});
        drop(first);
        assert!(registered(), "the second still takes connections");
        drop(second);
        assert!(!registered());
    }

    /// A connection steered to a core no server serves is closed.
    #[cfg(not(compio_sim))]
    #[test]
    fn a_connection_steered_to_an_unserved_core_is_closed() {
        use std::io::Read;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bound");
        let mut client = std::net::TcpStream::connect(listener.local_addr().expect("an address"))
            .expect("connected");
        let (socket, _) = listener.accept().expect("accepted");
        let core = Core::group(2).nth(1).expect("a core");
        let moving = Moving {
            socket,
            rest: Bytes::new(),
            tx_zerocopy: None,
        };
        arrive(core.core_group().id(), core.id(), moving);
        let mut buf = [0; 1];
        assert_eq!(client.read(&mut buf).expect("closed"), 0);
    }
}

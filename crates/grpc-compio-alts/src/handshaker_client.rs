//! Runs the handshake state machine over a `DoHandshake` call to the
//! handshaker service and the byte stream to the peer.
//!
//! Each handshake is one `DoHandshake` call. At most
//! `max_concurrent_handshakes` handshakes per side (client, server) run at
//! once on a core; the rest wait their turn in arrival order and start as
//! slots free up. A handshake takes its slot when its call to the service
//! starts: on the server, once the client's first bytes arrived.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;

use bytes::BytesMut;
use futures_channel::mpsc;
use futures_channel::oneshot;
use grpc_compio::client::Channel;
use grpc_compio::codec::Streaming;
use grpc_compio::transport::AsyncRead;
use grpc_compio::transport::AsyncWrite;

use crate::handshake::Action;
use crate::handshake::ClientOptions;
use crate::handshake::Handshake;
use crate::handshake::HandshakeError;
use crate::handshake::HandshakeResult;
use crate::handshake::ServerOptions;
use crate::pb;
use crate::pb::handshaker_service_client::HandshakerServiceClient;

/// How much is read from the peer at a time.
const READ_SIZE: usize = 16 * 1024;

/// Runs the client side of an ALTS handshake on `io`, with the handshaker
/// service behind `channel`. Returns the result and the stream, positioned
/// after the handshake (bytes the peer already sent past it are in the
/// result's `leftover`).
pub(crate) async fn client_handshake<S>(
    channel: Channel,
    io: S,
    options: &ClientOptions,
) -> Result<(HandshakeResult, S), HandshakeError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let slot = (Role::Client, options.max_concurrent_handshakes);
    drive(channel, io, Handshake::client(options), slot).await
}

/// Runs the server side of an ALTS handshake on `io`; see
/// [`client_handshake`].
pub(crate) async fn server_handshake<S>(
    channel: Channel,
    io: S,
    options: &ServerOptions,
) -> Result<(HandshakeResult, S), HandshakeError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let slot = (Role::Server, options.max_concurrent_handshakes);
    drive(channel, io, Handshake::server(options), slot).await
}

async fn drive<S>(
    channel: Channel,
    mut io: S,
    mut handshake: Handshake,
    (role, max_concurrent): (Role, usize),
) -> Result<(HandshakeResult, S), HandshakeError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    let client = HandshakerServiceClient::new(channel);
    let (requests, receiver) = mpsc::unbounded::<pb::HandshakerReq>();
    let mut receiver = Some(receiver);
    // The call starts with the first request.
    let mut responses: Option<Streaming<pb::HandshakerResp>> = None;
    let mut permit = None;
    let mut action = handshake.start()?;
    loop {
        action = match action {
            Action::SendToService(request) => {
                // If the call already ended, the response read below says so.
                let _ = requests.unbounded_send(*request);
                let stream = match &mut responses {
                    Some(stream) => stream,
                    None => {
                        // The slot is taken when the call starts, as gRPC C++ does: a
                        // server only after its peer spoke, so a server waiting for
                        // a slot never holds up a client that holds one.
                        permit = Some(Permit::acquire(role, max_concurrent).await);
                        let receiver = receiver.take().expect("the call starts only once");
                        let response = client
                            .do_handshake(receiver)
                            .await
                            .map_err(HandshakeError::Rpc)?;
                        responses.insert(response.into_inner())
                    }
                };
                match stream.message().await {
                    Ok(Some(response)) => handshake.handle_response(response)?,
                    Ok(None) => return Err(handshake.handle_service_closed()),
                    Err(status) => return Err(HandshakeError::Rpc(status)),
                }
            }
            Action::SendToPeer(bytes) => {
                io.write_all(&bytes).await?;
                io.flush().await?;
                handshake.handle_peer_written()?
            }
            Action::ReadPeer => {
                let mut buf = BytesMut::with_capacity(READ_SIZE);
                if io.read_buf(&mut buf).await? == 0 {
                    return Err(handshake.handle_peer_closed());
                }
                handshake.handle_peer_bytes(buf.freeze())?
            }
            Action::Done(result) => {
                // Half-close, and let the service end the call, as gRPC C++
                // waits for the call's status before finishing. How it ends
                // doesn't matter any more.
                drop(requests);
                let mut stream = responses.expect("a result arrives on the call");
                while let Ok(Some(_)) = stream.message().await {}
                drop(permit);
                return Ok((*result, io));
            }
        };
    }
}

/// Which side's handshakes a slot counts toward.
#[derive(Debug, Clone, Copy)]
enum Role {
    Client,
    Server,
}

/// The handshakes in progress on this core for one side, and those waiting
/// for a slot.
#[derive(Default)]
struct Limiter {
    running: Cell<usize>,
    waiting: RefCell<VecDeque<oneshot::Sender<()>>>,
}

thread_local! {
    static CLIENT_LIMITER: Limiter = Limiter::default();
    static SERVER_LIMITER: Limiter = Limiter::default();
}

fn with_limiter<T>(role: Role, f: impl FnOnce(&Limiter) -> T) -> T {
    match role {
        Role::Client => CLIENT_LIMITER.with(f),
        Role::Server => SERVER_LIMITER.with(f),
    }
}

/// A slot for one handshake; dropping it hands the slot to the next waiter.
#[derive(Debug)]
struct Permit {
    role: Role,
}

impl Permit {
    async fn acquire(role: Role, max: usize) -> Permit {
        let receiver = with_limiter(role, |limiter| {
            if limiter.running.get() < max.max(1) {
                limiter.running.set(limiter.running.get() + 1);
                None
            } else {
                let (sender, receiver) = oneshot::channel();
                limiter.waiting.borrow_mut().push_back(sender);
                Some(receiver)
            }
        });
        if let Some(receiver) = receiver {
            let mut waiter = Waiter {
                role,
                receiver: Some(receiver),
            };
            // A sender is dropped only after a successful send (the slot is
            // ours) or with the limiter at thread exit.
            let receiver = waiter.receiver.as_mut().expect("set above");
            let _ = receiver.await;
            waiter.receiver = None;
        }
        Permit { role }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        release(self.role);
    }
}

/// Hands a slot to the oldest waiter still waiting, or frees it.
fn release(role: Role) {
    with_limiter(role, |limiter| {
        loop {
            let next = limiter.waiting.borrow_mut().pop_front();
            match next {
                // A waiter that gave up has dropped its receiver.
                Some(sender) => {
                    if sender.send(()).is_ok() {
                        return;
                    }
                }
                None => {
                    limiter.running.set(limiter.running.get() - 1);
                    return;
                }
            }
        }
    });
}

/// A queued acquire. If it is dropped after a slot was handed to it but
/// before it saw that, it passes the slot on.
struct Waiter {
    role: Role,
    receiver: Option<oneshot::Receiver<()>>,
}

impl Drop for Waiter {
    fn drop(&mut self) {
        if let Some(mut receiver) = self.receiver.take() {
            receiver.close();
            if let Ok(Some(())) = receiver.try_recv() {
                release(self.role);
            }
        }
    }
}

#[cfg(test)]
#[path = "handshaker_client_tests.rs"]
mod tests;

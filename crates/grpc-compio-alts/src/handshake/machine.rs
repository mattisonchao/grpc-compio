//! The handshake state machine.
//!
//! The driver feeds it events (peer bytes, service responses, "the bytes
//! were written") and does what each returned [`Action`] says. Exactly one
//! action is outstanding at a time, so the driver never has to queue:
//!
//! ```text
//! client: start ─► SendToService(client_start)
//! server: start ─► ReadPeer ─► peer bytes ─► SendToService(server_start)
//! response ─► [SendToPeer(out_frames) ─► written] ─► ReadPeer | Done(result)
//! peer bytes ─► SendToService(next)
//! ```

use std::collections::HashMap;

use bytes::Bytes;

use super::error::HandshakeError;
use super::options::APPLICATION_PROTOCOL;
use super::options::ClientOptions;
use super::options::ServerOptions;
use super::result::HandshakeResult;
use super::result::local_rpc_versions;
use crate::pb;
use crate::pb::handshaker_req::ReqOneof;
use crate::pb::identity::IdentityOneof;

/// What the driver does next.
#[derive(Debug, PartialEq)]
pub(crate) enum Action {
    /// Send this request on the `DoHandshake` stream, then wait for its
    /// response and pass it to [`Handshake::handle_response`].
    SendToService(Box<pb::HandshakerReq>),
    /// Write these bytes to the peer, then call
    /// [`Handshake::handle_peer_written`].
    SendToPeer(Bytes),
    /// Read from the peer and pass what arrives to
    /// [`Handshake::handle_peer_bytes`] (or, at end of stream,
    /// [`Handshake::handle_peer_closed`]).
    ReadPeer,
    /// The handshake is done.
    Done(Box<HandshakeResult>),
}

#[derive(Debug)]
enum Side {
    Client(ClientOptions),
    Server(ServerOptions),
}

#[derive(Debug)]
enum State {
    /// `start` not called yet.
    Idle,
    /// Waiting for bytes from the peer.
    AwaitingPeer,
    /// Waiting for the service's response to the last request.
    AwaitingService,
    /// Waiting for the driver to write the service's out frames to the
    /// peer; holds the result if the response carried one.
    WritingPeer(Option<Box<HandshakeResult>>),
    /// Done or failed: no more events.
    Finished,
}

/// One side of one ALTS handshake.
#[derive(Debug)]
pub(crate) struct Handshake {
    side: Side,
    state: State,
    /// Whether the start request went out.
    started: bool,
    /// The peer bytes sent in the last request: `bytes_consumed` in the
    /// final response counts into these, and the rest is leftover.
    last_in: Bytes,
}

impl Handshake {
    /// The client side of a handshake.
    pub(crate) fn client(options: &ClientOptions) -> Handshake {
        Handshake::new(Side::Client(options.clone()))
    }

    /// The server side of a handshake.
    pub(crate) fn server(options: &ServerOptions) -> Handshake {
        Handshake::new(Side::Server(options.clone()))
    }

    fn new(side: Side) -> Handshake {
        Handshake {
            side,
            state: State::Idle,
            started: false,
            last_in: Bytes::new(),
        }
    }

    /// Starts the handshake: the client sends its start request; the server
    /// first waits for the client's opening bytes.
    pub(crate) fn start(&mut self) -> Result<Action, HandshakeError> {
        if !matches!(self.state, State::Idle) {
            return Err(self.fail(HandshakeError::WrongState("start")));
        }
        match &self.side {
            Side::Client(options) => {
                let request = client_start(options);
                self.started = true;
                self.state = State::AwaitingService;
                Ok(Action::SendToService(Box::new(request)))
            }
            Side::Server(_) => {
                self.state = State::AwaitingPeer;
                Ok(Action::ReadPeer)
            }
        }
    }

    /// Bytes arrived from the peer: they go to the service.
    pub(crate) fn handle_peer_bytes(&mut self, bytes: Bytes) -> Result<Action, HandshakeError> {
        if !matches!(self.state, State::AwaitingPeer) {
            return Err(self.fail(HandshakeError::WrongState("peer bytes")));
        }
        let request = match (&self.side, self.started) {
            (Side::Server(options), false) => server_start(options, &bytes),
            _ => next(&bytes),
        };
        self.started = true;
        self.last_in = bytes;
        self.state = State::AwaitingService;
        Ok(Action::SendToService(Box::new(request)))
    }

    /// The peer closed its end before the handshake finished.
    pub(crate) fn handle_peer_closed(&mut self) -> HandshakeError {
        self.fail(HandshakeError::PeerClosed)
    }

    /// The service ended the call without a (further) response.
    pub(crate) fn handle_service_closed(&mut self) -> HandshakeError {
        self.fail(HandshakeError::ServiceClosed)
    }

    /// The service answered the last request.
    pub(crate) fn handle_response(
        &mut self,
        response: pb::HandshakerResp,
    ) -> Result<Action, HandshakeError> {
        if !matches!(self.state, State::AwaitingService) {
            return Err(self.fail(HandshakeError::WrongState("a service response")));
        }
        let result = self.check_response(response.status, response.result, response.bytes_consumed);
        let result = match result {
            Ok(result) => result,
            Err(e) => return Err(self.fail(e)),
        };
        if response.out_frames.is_empty() {
            Ok(self.after_peer_write(result))
        } else {
            self.state = State::WritingPeer(result);
            Ok(Action::SendToPeer(Bytes::from(response.out_frames)))
        }
    }

    /// The bytes of the last [`Action::SendToPeer`] were written.
    pub(crate) fn handle_peer_written(&mut self) -> Result<Action, HandshakeError> {
        match std::mem::replace(&mut self.state, State::Finished) {
            State::WritingPeer(result) => Ok(self.after_peer_write(result)),
            _ => Err(HandshakeError::WrongState("a peer write")),
        }
    }

    fn check_response(
        &self,
        status: Option<pb::HandshakerStatus>,
        result: Option<pb::HandshakerResult>,
        bytes_consumed: u32,
    ) -> Result<Option<Box<HandshakeResult>>, HandshakeError> {
        let status = status.ok_or(HandshakeError::MissingStatus)?;
        if status.code != 0 {
            return Err(HandshakeError::Service {
                code: status.code,
                details: status.details,
            });
        }
        let Some(result) = result else {
            return Ok(None);
        };
        // usize is at least 32 bits on every target grpc-compio supports.
        let consumed = (bytes_consumed as usize).min(self.last_in.len());
        let leftover = self.last_in.slice(consumed..);
        let (max_frame_size, targets) = match &self.side {
            Side::Client(options) => (
                options.max_frame_size,
                options.target_service_accounts.as_slice(),
            ),
            Side::Server(options) => (options.max_frame_size, &[][..]),
        };
        let result = HandshakeResult::from_service(result, leftover, max_frame_size, targets)?;
        Ok(Some(Box::new(result)))
    }

    fn after_peer_write(&mut self, result: Option<Box<HandshakeResult>>) -> Action {
        match result {
            Some(result) => {
                self.state = State::Finished;
                Action::Done(result)
            }
            None => {
                self.state = State::AwaitingPeer;
                Action::ReadPeer
            }
        }
    }

    fn fail(&mut self, error: HandshakeError) -> HandshakeError {
        self.state = State::Finished;
        error
    }
}

fn service_account_identity(account: &str) -> pb::Identity {
    pb::Identity {
        identity_oneof: Some(IdentityOneof::ServiceAccount(account.to_owned())),
        attributes: HashMap::new(),
    }
}

fn frame_size_field(max_frame_size: usize) -> u32 {
    u32::try_from(max_frame_size).unwrap_or(u32::MAX)
}

fn client_start(options: &ClientOptions) -> pb::HandshakerReq {
    let start = pb::StartClientHandshakeReq {
        handshake_security_protocol: pb::HandshakeProtocol::Alts.into(),
        application_protocols: vec![APPLICATION_PROTOCOL.to_owned()],
        record_protocols: options.record_protocols.clone(),
        target_identities: options
            .target_service_accounts
            .iter()
            .map(|account| service_account_identity(account))
            .collect(),
        local_identity: options
            .local_service_account
            .as_deref()
            .map(service_account_identity),
        target_name: options.target_name.clone(),
        rpc_versions: Some(local_rpc_versions()),
        max_frame_size: frame_size_field(options.max_frame_size),
        ..pb::StartClientHandshakeReq::default()
    };
    pb::HandshakerReq {
        req_oneof: Some(ReqOneof::ClientStart(start)),
    }
}

fn server_start(options: &ServerOptions, in_bytes: &[u8]) -> pb::HandshakerReq {
    let parameters = pb::ServerHandshakeParameters {
        record_protocols: options.record_protocols.clone(),
        local_identities: options
            .local_service_accounts
            .iter()
            .map(|account| service_account_identity(account))
            .collect(),
        token: None,
    };
    let start = pb::StartServerHandshakeReq {
        application_protocols: vec![APPLICATION_PROTOCOL.to_owned()],
        handshake_parameters: HashMap::from([(pb::HandshakeProtocol::Alts.into(), parameters)]),
        in_bytes: in_bytes.to_vec(),
        rpc_versions: Some(local_rpc_versions()),
        max_frame_size: frame_size_field(options.max_frame_size),
        ..pb::StartServerHandshakeReq::default()
    };
    pb::HandshakerReq {
        req_oneof: Some(ReqOneof::ServerStart(start)),
    }
}

fn next(in_bytes: &[u8]) -> pb::HandshakerReq {
    pb::HandshakerReq {
        req_oneof: Some(ReqOneof::Next(pb::NextHandshakeMessageReq {
            in_bytes: in_bytes.to_vec(),
            network_latency_ms: 0,
        })),
    }
}

#[cfg(test)]
#[path = "machine_tests.rs"]
mod tests;

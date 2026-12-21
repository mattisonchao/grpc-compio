//! A fake ALTS handshaker service for tests.
//!
//! It serves `grpc.gcp.HandshakerService` with a trivial two-party exchange
//! of its own (no cryptography) and gives both sides of one handshake the
//! same key data and each other's identities, so the handshake driver and
//! the record protocol can be tested without Google Cloud. Switches in
//! [`Faults`] make it fail in the ways a real service can.
//!
//! The exchange, in frames of `[kind: u8][length: u16 BE][payload]`:
//!
//! ```text
//! client                                        server
//!   HELLO  (client nonce: 8 bytes, client account) ─►
//!   ◄─ REPLY  (server nonce: 8 bytes, server account)
//!   FINISH (empty) ─►
//! ```
//!
//! The client's service hands out its result with FINISH; the server's when
//! FINISH arrives. The key data is derived from the two nonces.
//!
//! The including crate must have `pb` (the `grpc.gcp` messages) at its root:
//! the library's unit tests include this file with `#[path]`, and an
//! integration test does `use grpc_compio_alts::pb;` at its root.

#![allow(dead_code)]

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use futures_channel::mpsc;
use grpc_compio::Request;
use grpc_compio::Response;
use grpc_compio::Status;
use grpc_compio::codec::Streaming;

use crate::pb;
use crate::pb::handshaker_req::ReqOneof;
use crate::pb::handshaker_service_server::HandshakerService;
use crate::pb::handshaker_service_server::HandshakerServiceServer;
use crate::pb::identity::IdentityOneof;
use crate::pb::rpc_protocol_versions::Version;

const HELLO: u8 = 1;
const REPLY: u8 = 2;
const FINISH: u8 = 3;

/// The client's account when its start request names none.
pub const DEFAULT_CLIENT_ACCOUNT: &str = "client@fake.iam.gserviceaccount.com";
/// The server's account when its start request names none.
pub const DEFAULT_SERVER_ACCOUNT: &str = "server@fake.iam.gserviceaccount.com";
/// The record protocol every result names.
pub const RECORD_PROTOCOL: &str = "ALTSRP_GCM_AES128_REKEY";
/// The key data length every result carries.
pub const KEY_LEN: usize = 44;
/// The frame size every result names.
pub const FRAME_SIZE: u32 = 64 * 1024;
/// The peer attribute every result carries.
pub const ATTRIBUTE: (&str, &str) = ("fake", "yes");

/// Ways to make the fake fail. Steps count the requests of one
/// `DoHandshake` call from 0 (the start request).
#[derive(Debug, Clone, Default)]
pub struct Faults {
    /// Answer this step with a non-OK `HandshakerStatus` (code, details).
    pub status_at: Option<(usize, u32, String)>,
    /// End the call with this gRPC error instead of answering this step.
    pub rpc_error_at: Option<usize>,
    /// End the call (OK) without answering this step.
    pub close_at: Option<usize>,
    /// Report these as the peer's RPC versions.
    pub peer_rpc_versions: Option<(u32, u32, u32, u32)>,
    /// Report this as the peer's account, whatever the peer said.
    pub peer_account: Option<String>,
    /// Don't refuse a client whose peer isn't one of its targets (so the
    /// client's own check is what refuses it).
    pub ignore_targets: bool,
    /// Answer every request without a status.
    pub omit_status: bool,
}

#[derive(Debug, Default)]
struct Shared {
    faults: RefCell<Faults>,
    /// Calls in progress, and the most there were at once.
    active: Cell<usize>,
    max_active: Cell<usize>,
    calls: Cell<usize>,
    /// Connections accepted by a server that counts them (see `gate`).
    connections: Cell<usize>,
    /// Every request seen, in order, across calls.
    requests: RefCell<Vec<pb::HandshakerReq>>,
    nonce: Cell<u64>,
}

/// The fake service. Clones share state, so a test keeps one to read the
/// counters while the server serves another.
#[derive(Debug, Clone, Default)]
pub struct FakeHandshaker {
    shared: Rc<Shared>,
}

impl FakeHandshaker {
    /// A fake that fails as `faults` says.
    pub fn with_faults(faults: Faults) -> FakeHandshaker {
        let fake = FakeHandshaker::default();
        *fake.shared.faults.borrow_mut() = faults;
        fake
    }

    /// The service to add to a server.
    pub fn service(&self) -> HandshakerServiceServer<FakeHandshaker> {
        HandshakerServiceServer::new(self.clone())
    }

    /// The most `DoHandshake` calls that were in progress at once.
    pub fn max_active(&self) -> usize {
        self.shared.max_active.get()
    }

    /// How many `DoHandshake` calls started.
    pub fn calls(&self) -> usize {
        self.shared.calls.get()
    }

    /// How many connections the server serving this fake accepted, if it
    /// counts them with [`gate`](Self::gate).
    pub fn connections(&self) -> usize {
        self.shared.connections.get()
    }

    /// A connection gate for the fake's server that counts the connections
    /// it accepts, and serves them all.
    pub fn gate(
        &self,
    ) -> impl Fn(&grpc_compio::server::IncomingConnection) -> grpc_compio::server::Admission + use<>
    {
        let shared = Rc::clone(&self.shared);
        move |_| {
            shared.connections.set(shared.connections.get() + 1);
            grpc_compio::server::Admission::serve()
        }
    }

    /// Every request received so far.
    pub fn requests(&self) -> Vec<pb::HandshakerReq> {
        self.shared.requests.borrow().clone()
    }

    fn next_nonce(&self) -> u64 {
        let n = self.shared.nonce.get().wrapping_add(0x9e37_79b9_7f4a_7c15);
        self.shared.nonce.set(n);
        n
    }
}

impl HandshakerService for FakeHandshaker {
    type DoHandshakeStream = mpsc::UnboundedReceiver<Result<pb::HandshakerResp, Status>>;

    async fn do_handshake(
        &self,
        request: Request<Streaming<pb::HandshakerReq>>,
    ) -> Result<Response<Self::DoHandshakeStream>, Status> {
        let (sender, receiver) = mpsc::unbounded();
        let fake = self.clone();
        let requests = request.into_inner();
        grpc_compio::rt::spawn(async move { fake.serve_call(requests, sender).await }).detach();
        Ok(Response::new(receiver))
    }
}

type Responses = mpsc::UnboundedSender<Result<pb::HandshakerResp, Status>>;

impl FakeHandshaker {
    async fn serve_call(&self, mut requests: Streaming<pb::HandshakerReq>, responses: Responses) {
        let shared = &self.shared;
        shared.calls.set(shared.calls.get() + 1);
        shared.active.set(shared.active.get() + 1);
        shared
            .max_active
            .set(shared.max_active.get().max(shared.active.get()));
        let mut call = Call::default();
        let mut step = 0;
        while let Ok(Some(request)) = requests.message().await {
            shared.requests.borrow_mut().push(request.clone());
            let faults = shared.faults.borrow().clone();
            if faults.close_at == Some(step) {
                break;
            }
            if faults.rpc_error_at == Some(step) {
                let _ = responses.unbounded_send(Err(Status::unavailable("fake: injected")));
                break;
            }
            let mut response = match &faults.status_at {
                Some((at, code, details)) if *at == step => error(*code, details),
                _ => call.answer(self, &faults, request),
            };
            if faults.omit_status {
                response.status = None;
            }
            let done =
                response.result.is_some() || response.status.as_ref().is_some_and(|s| s.code != 0);
            let _ = responses.unbounded_send(Ok(response));
            if done {
                break;
            }
            step += 1;
        }
        shared.active.set(shared.active.get() - 1);
    }
}

/// One `DoHandshake` call's progress.
#[derive(Debug, Default)]
struct Call {
    phase: Phase,
    /// Peer bytes not yet parsed into a frame.
    buffer: Vec<u8>,
}

#[derive(Debug, Default)]
enum Phase {
    #[default]
    Initial,
    /// Client: HELLO sent, waiting for REPLY.
    ClientWaitReply {
        account: String,
        targets: Vec<String>,
        nonce: u64,
    },
    /// Server: waiting for HELLO.
    ServerWaitHello {
        account: String,
    },
    /// Server: REPLY sent, waiting for FINISH.
    ServerWaitFinish {
        account: String,
        peer: String,
        key: Vec<u8>,
    },
    Done,
}

impl Call {
    fn answer(
        &mut self,
        fake: &FakeHandshaker,
        faults: &Faults,
        request: pb::HandshakerReq,
    ) -> pb::HandshakerResp {
        match (std::mem::take(&mut self.phase), request.req_oneof) {
            (Phase::Initial, Some(ReqOneof::ClientStart(start))) => {
                if start.application_protocols.is_empty() || start.record_protocols.is_empty() {
                    return error(3, "fake: start needs application and record protocols");
                }
                let account = start
                    .local_identity
                    .as_ref()
                    .and_then(account_of)
                    .unwrap_or(DEFAULT_CLIENT_ACCOUNT)
                    .to_owned();
                let targets = start
                    .target_identities
                    .iter()
                    .filter_map(account_of)
                    .map(str::to_owned)
                    .collect();
                let nonce = fake.next_nonce();
                let out = frame(
                    HELLO,
                    &[&nonce.to_be_bytes()[..], account.as_bytes()].concat(),
                );
                self.phase = Phase::ClientWaitReply {
                    account,
                    targets,
                    nonce,
                };
                ok(out, 0, None)
            }
            (Phase::Initial, Some(ReqOneof::ServerStart(start))) => {
                let Some(parameters) = start
                    .handshake_parameters
                    .get(&i32::from(pb::HandshakeProtocol::Alts))
                else {
                    return error(3, "fake: no ALTS handshake parameters");
                };
                let account = parameters
                    .local_identities
                    .first()
                    .and_then(account_of)
                    .unwrap_or(DEFAULT_SERVER_ACCOUNT)
                    .to_owned();
                self.phase = Phase::ServerWaitHello { account };
                self.server_input(fake, faults, start.in_bytes)
            }
            (
                phase @ (Phase::ClientWaitReply { .. }
                | Phase::ServerWaitHello { .. }
                | Phase::ServerWaitFinish { .. }),
                Some(ReqOneof::Next(next)),
            ) => {
                self.phase = phase;
                if matches!(self.phase, Phase::ClientWaitReply { .. }) {
                    self.client_input(faults, next.in_bytes)
                } else {
                    self.server_input(fake, faults, next.in_bytes)
                }
            }
            _ => error(9, "fake: wrong handshake state"),
        }
    }

    fn client_input(&mut self, faults: &Faults, input: Vec<u8>) -> pb::HandshakerResp {
        let len = input.len();
        self.buffer.extend_from_slice(&input);
        let Some((kind, payload, rest)) = parse(&self.buffer) else {
            return ok(Vec::new(), len, None);
        };
        if kind != REPLY || payload.len() < 8 {
            return error(2, "fake: expected REPLY");
        }
        let Phase::ClientWaitReply {
            account,
            targets,
            nonce,
        } = std::mem::take(&mut self.phase)
        else {
            unreachable!("client_input runs only while waiting for REPLY");
        };
        let server_nonce = u64::from_be_bytes(payload[..8].try_into().expect("8 bytes"));
        let peer = String::from_utf8_lossy(&payload[8..]).into_owned();
        if !targets.is_empty() && !targets.contains(&peer) && !faults.ignore_targets {
            return error(7, "fake: peer is not a target");
        }
        let consumed = len - rest;
        self.buffer.clear();
        let result = result(faults, &account, &peer, derive_key(nonce, server_nonce));
        ok(frame(FINISH, &[]), consumed, Some(result))
    }

    fn server_input(
        &mut self,
        fake: &FakeHandshaker,
        faults: &Faults,
        input: Vec<u8>,
    ) -> pb::HandshakerResp {
        let len = input.len();
        self.buffer.extend_from_slice(&input);
        let Some((kind, payload, rest)) = parse(&self.buffer) else {
            return ok(Vec::new(), len, None);
        };
        let rest_bytes = self.buffer[self.buffer.len() - rest..].to_vec();
        match (std::mem::take(&mut self.phase), kind) {
            (Phase::ServerWaitHello { account }, HELLO) if payload.len() >= 8 => {
                let client_nonce = u64::from_be_bytes(payload[..8].try_into().expect("8 bytes"));
                let peer = String::from_utf8_lossy(&payload[8..]).into_owned();
                let nonce = fake.next_nonce();
                let out = frame(
                    REPLY,
                    &[&nonce.to_be_bytes()[..], account.as_bytes()].concat(),
                );
                self.buffer = rest_bytes;
                self.phase = Phase::ServerWaitFinish {
                    account,
                    peer,
                    key: derive_key(client_nonce, nonce),
                };
                ok(out, len - rest, None)
            }
            (Phase::ServerWaitFinish { account, peer, key }, FINISH) => {
                self.buffer.clear();
                self.phase = Phase::Done;
                ok(
                    Vec::new(),
                    len - rest,
                    Some(result(faults, &account, &peer, key)),
                )
            }
            _ => error(2, "fake: unexpected frame"),
        }
    }
}

fn account_of(identity: &pb::Identity) -> Option<&str> {
    match &identity.identity_oneof {
        Some(IdentityOneof::ServiceAccount(account)) => Some(account),
        _ => None,
    }
}

fn identity(account: &str) -> pb::Identity {
    pb::Identity {
        identity_oneof: Some(IdentityOneof::ServiceAccount(account.to_owned())),
        attributes: HashMap::new(),
    }
}

/// A frame of `kind` around `payload`.
pub fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let len = u16::try_from(payload.len()).expect("fake frames are short");
    [&[kind][..], &len.to_be_bytes(), payload].concat()
}

/// The first whole frame in `buf`: its kind, payload, and how many bytes
/// follow it.
fn parse(buf: &[u8]) -> Option<(u8, &[u8], usize)> {
    let header = buf.get(..3)?;
    let len = usize::from(u16::from_be_bytes([header[1], header[2]]));
    let payload = buf.get(3..3 + len)?;
    Some((header[0], payload, buf.len() - 3 - len))
}

/// Key data both sides compute alike from the two nonces.
fn derive_key(client_nonce: u64, server_nonce: u64) -> Vec<u8> {
    let mut state = client_nonce ^ server_nonce.rotate_left(32);
    let mut key = Vec::with_capacity(KEY_LEN + 4);
    while key.len() < KEY_LEN {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        key.extend_from_slice(&(z ^ (z >> 31)).to_le_bytes());
    }
    key.truncate(KEY_LEN);
    key
}

fn result(faults: &Faults, local: &str, peer: &str, key: Vec<u8>) -> pb::HandshakerResult {
    let (max_major, max_minor, min_major, min_minor) =
        faults.peer_rpc_versions.unwrap_or((2, 1, 2, 1));
    let mut peer_identity = identity(faults.peer_account.as_deref().unwrap_or(peer));
    peer_identity
        .attributes
        .insert(ATTRIBUTE.0.to_owned(), ATTRIBUTE.1.to_owned());
    pb::HandshakerResult {
        application_protocol: "grpc".to_owned(),
        record_protocol: RECORD_PROTOCOL.to_owned(),
        key_data: key,
        peer_identity: Some(peer_identity),
        local_identity: Some(identity(local)),
        keep_channel_open: false,
        peer_rpc_versions: Some(pb::RpcProtocolVersions {
            max_rpc_version: Some(Version {
                major: max_major,
                minor: max_minor,
            }),
            min_rpc_version: Some(Version {
                major: min_major,
                minor: min_minor,
            }),
        }),
        max_frame_size: FRAME_SIZE,
        transport_protocol: None,
    }
}

fn ok(
    out_frames: Vec<u8>,
    consumed: usize,
    result: Option<pb::HandshakerResult>,
) -> pb::HandshakerResp {
    pb::HandshakerResp {
        out_frames,
        bytes_consumed: u32::try_from(consumed).expect("fake inputs are short"),
        result,
        status: Some(pb::HandshakerStatus {
            code: 0,
            details: String::new(),
        }),
    }
}

fn error(code: u32, details: &str) -> pb::HandshakerResp {
    pb::HandshakerResp {
        status: Some(pb::HandshakerStatus {
            code,
            details: details.to_owned(),
        }),
        ..pb::HandshakerResp::default()
    }
}

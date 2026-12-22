//! Overload protection: the most connections a slot serves, the most calls
//! a connection runs (the rest wait, deadlines running), and load shedding
//! with `RESOURCE_EXHAUSTED`.

use crate::common;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::common::placements::HashPlacement;
use bytes::Bytes;
use common::script::{open, path, script};
use common::{call, connect, framed, read_answer, request};
use grpc_compio::channelz::Channelz;
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{Route, RouteKey, RouteRequest};
use grpc_compio::server::Call;
use grpc_compio::server::{LoadShed, Server};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan, OverloadEvent};
use grpc_compio::{Code, Request, Status, rt};

mod connections;
mod memory;
mod queue;
mod retries;

/// Echoes the request.
fn echo() -> common::script::Script {
    script(|mut call: Call| async move {
        match call.requests.message().await {
            Ok(Some(message)) => {
                let _ = call.responses.send_message(message).await;
                Status::ok("")
            }
            Ok(None) => Status::ok(""),
            Err(status) => status,
        }
    })
}

/// One echo call on a new connection: its answer's code, or `None` when
/// the server closed the connection before answering.
async fn call_on_new_connection(addr: SocketAddr) -> Option<Code> {
    let attempt = async {
        let io = rt::TcpStream::connect(addr).await.ok()?;
        let (send, conn) = h2::client::handshake(io).await.ok()?;
        rt::spawn(async move {
            let _ = conn.await;
        })
        .detach();
        let mut send = send.ready().await.ok()?;
        let (response, mut stream) = send.send_request(request(&path("Echo"), &[]), false).ok()?;
        stream.send_data(framed(b"hi"), true).ok()?;
        let response = response.await.ok()?;
        let mut body = response.into_body();
        while let Some(chunk) = body.data().await {
            chunk.ok()?;
        }
        let trailers = body.trailers().await.ok()??;
        Some(Status::from_header_map(&trailers)?.code())
    };
    rt::timeout(Duration::from_secs(5), attempt)
        .await
        .expect("the server answers or closes within 5 s")
}

/// Keeps what overload protection told the observer.
#[derive(Clone, Default)]
struct Events(Arc<Mutex<Vec<OverloadEvent>>>);

struct Quiet;

impl CallSpan for Quiet {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

impl CallObserver for Events {
    type Span = Quiet;
    fn on_start(&self, _call: &CallInfo<'_>) -> Quiet {
        Quiet
    }
    fn on_overload(&self, event: OverloadEvent) {
        self.0.lock().unwrap().push(event);
    }
}

/// Waits until `done` says so, for at most 10 s.
async fn until(what: &str, done: impl Fn() -> bool) {
    let give_up = rt::now() + Duration::from_secs(10);
    while !done() {
        assert!(rt::now() < give_up, "{what}: not within 10 s");
        rt::sleep(MS).await;
    }
}

const MS: Duration = Duration::from_millis(1);

/// An echo service that counts the handlers that started.
fn counted_echo() -> (common::script::Script, Started) {
    let started = Started::default();
    (echo_counting(&started), started)
}

/// How many handlers started.
#[derive(Clone, Default)]
struct Started(Arc<AtomicUsize>);

impl Started {
    fn get(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

/// An echo service that counts the handlers that started in `started`.
fn echo_counting(started: &Started) -> common::script::Script {
    let started = started.clone();
    script(move |mut call: Call| {
        started.0.fetch_add(1, Ordering::SeqCst);
        async move {
            match call.requests.message().await {
                Ok(Some(message)) => {
                    let _ = call.responses.send_message(message).await;
                    Status::ok("")
                }
                Ok(None) => Status::ok(""),
                Err(status) => status,
            }
        }
    })
}

/// An echo call that waits for its request: its handler runs until
/// `release` sends it.
async fn held(h2: &h2::client::SendRequest<Bytes>) -> Held {
    held_with(h2, &[]).await
}

async fn held_with(h2: &h2::client::SendRequest<Bytes>, extra: &[(&str, &str)]) -> Held {
    let (response, tx) = open(h2, request(&path("Echo"), extra)).await;
    Held { response, tx }
}

struct Held {
    response: h2::client::ResponseFuture,
    tx: h2::SendStream<Bytes>,
}

impl Held {
    /// Sends the request; its answer.
    async fn release(mut self, message: &'static [u8]) -> common::Answer {
        self.tx.send_data(framed(message), true).unwrap();
        read_answer(self.response).await
    }

    async fn answer(self) -> common::Answer {
        read_answer(self.response).await
    }
}

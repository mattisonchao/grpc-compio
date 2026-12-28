//! Shielded services (`Service::is_shielded`) over HTTP/2, with a raw h2
//! client: for every kind of call, a handler runs on after its client reset
//! the call, its connection broke, or its deadline passed; its token fires,
//! its reads and sends fail CANCELLED, and the client sees what it sees
//! without the shield. A shutdown waits for such a handler, and cancels it
//! once its grace has passed. It counts against the concurrency limit until
//! it ends. Without the shield, the handler is dropped. On compio.

use crate::common;

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use common::script::*;
use common::*;
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, CallerGone, Grpc, HandlerPanics, LoadShed, Server};
use grpc_compio::service::{Interceptor, Next};
use grpc_compio::{Code, Request, Response, Status, rt};

/// The kinds of call, as the handler and the client use them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Unary,
    ClientStreaming,
    ServerStreaming,
    Bidi,
}

impl Kind {
    pub const ALL: [Kind; 4] = [
        Kind::Unary,
        Kind::ClientStreaming,
        Kind::ServerStreaming,
        Kind::Bidi,
    ];

    /// The client keeps the request open after its first message.
    pub fn streams_requests(self) -> bool {
        matches!(self, Kind::ClientStreaming | Kind::Bidi)
    }

    /// The handler sends a message before its caller goes.
    pub fn streams_responses(self) -> bool {
        matches!(self, Kind::ServerStreaming | Kind::Bidi)
    }
}

/// How the caller goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The client resets the call.
    Reset,
    /// The client's connection closes under the call.
    Broken,
    /// The call's deadline passes.
    Deadline,
}

/// What the handlers saw: whether their call had a token, and, once the
/// caller had gone, whether the token fired and the codes the next read
/// and send failed with.
#[derive(Clone, Default)]
pub struct After {
    token: Rc<Cell<Option<bool>>>,
    then: Rc<RefCell<Option<(bool, Code, Code)>>>,
}

impl After {
    pub fn had_token(&self) -> Option<bool> {
        self.token.get()
    }

    pub fn get(&self) -> Option<(bool, Code, Code)> {
        *self.then.borrow()
    }
}

/// The deadline of a call whose fault is [`Fault::Deadline`].
pub const SHORT: &str = "300m";

/// A handler for `kind`: it reads the first request message and, if the
/// kind streams responses, sends one. Then it waits for its token to fire
/// (for ever without one), and for `go`; it reads and sends once more,
/// notes in `after` how that went, and ends OK.
pub fn handler(seen: &Seen, kind: Kind, go: &Trigger, after: &After) -> Script {
    let (seen, after, go) = (seen.clone(), after.clone(), go.clone());
    script(move |mut call: Call| {
        let guard = seen.start(&call);
        let (seen, after, go) = (seen.clone(), after.clone(), go.clone());
        let caller = call.extensions_mut().get::<CallerGone>().cloned();
        after.token.set(Some(caller.is_some()));
        async move {
            let first = call.requests.message().await.unwrap().unwrap();
            if kind.streams_responses() {
                call.responses.send_message(first.clone()).await.unwrap();
            }
            seen.push(first);
            let Some(caller) = caller else {
                forever().await;
                unreachable!("forever ended");
            };
            caller.gone().await;
            go.wait().await;
            let read = call.requests.message().await.unwrap_err().code();
            let send = call.responses.send_message(Bytes::from_static(b"late"));
            let send = send.await.unwrap_err().code();
            *after.then.borrow_mut() = Some((caller.is_gone(), read, send));
            guard.finish(Status::ok(""))
        }
    })
}

/// A trigger already fired: the handler goes on as soon as its caller is
/// gone.
pub fn now() -> Trigger {
    let go = Trigger::default();
    go.fire();
    go
}

/// A client connection whose task the test holds: dropping it closes the
/// connection under its calls.
pub struct Client {
    pub h2: h2::client::SendRequest<Bytes>,
    pub connection: rt::JoinHandle<()>,
}

pub async fn client(addr: SocketAddr) -> Client {
    let io = rt::TcpStream::connect(addr).await.unwrap();
    let (h2, connection) = h2::client::handshake(io).await.unwrap();
    let connection = rt::spawn(async move {
        let _ = connection.await;
    });
    Client { h2, connection }
}

/// What a call keeps open on the client: its connection, unless it broke.
pub struct Held {
    _client: Option<Client>,
}

/// Starts a call of `kind`, with a deadline of [`SHORT`] for
/// [`Fault::Deadline`] (and 30 s otherwise), and its first exchange: the
/// handler has read the first message, and the client the first response
/// if the kind streams them. Then `fault` makes the caller go; the client's
/// view of the call's end is checked against what it is without a shield.
async fn call_and_go(client: Client, seen: &Seen, kind: Kind, fault: Fault) -> Held {
    let read = seen.messages.borrow().len() + 1;
    let timeout = if fault == Fault::Deadline {
        SHORT
    } else {
        "30S"
    };
    let (response, mut tx) = open(
        &client.h2,
        request(&path("x"), &[("grpc-timeout", timeout)]),
    )
    .await;
    tx.send_data(framed(b"first"), !kind.streams_requests())
        .unwrap();
    seen.read(read).await;
    let (mut response, mut body) = (Some(response), None);
    if kind.streams_responses() {
        let response = response.take().expect("not taken yet");
        let mut stream = response.await.unwrap().into_body();
        let mut buf = BytesMut::new();
        let message = next_message(&mut stream, &mut buf).await;
        assert_eq!(message.as_deref(), Some(&b"first"[..]));
        body = Some(stream);
    }
    match fault {
        Fault::Reset => {
            tx.send_reset(h2::Reason::CANCEL);
            Held {
                _client: Some(client),
            }
        }
        Fault::Broken => {
            drop(client.connection);
            Held { _client: None }
        }
        Fault::Deadline => {
            // DEADLINE_EXCEEDED, in trailers after the message or as
            // Trailers-Only.
            let headers = match body {
                Some(mut stream) => {
                    while let Some(chunk) = stream.data().await {
                        chunk.unwrap();
                    }
                    stream.trailers().await.unwrap().unwrap()
                }
                None => read_answer(response.expect("unread")).await.grpc().clone(),
            };
            let status = Status::from_header_map(&headers).unwrap();
            assert_eq!(status.code(), Code::DeadlineExceeded, "{kind:?}");
            Held {
                _client: Some(client),
            }
        }
    }
}

/// A shielded handler of `kind` whose caller goes by `fault` runs on to its
/// end: its token fired, and its read and send after it failed CANCELLED.
async fn runs_on(kind: Kind, fault: Fault) {
    let (seen, after) = (Seen::default(), After::default());
    let service = handler(&seen, kind, &now(), &after).shielded();
    let server = start(service, Server::builder()).await;
    let held = call_and_go(client(server.addr).await, &seen, kind, fault).await;
    assert_eq!(seen.ended().await, End::Finished, "{kind:?} {fault:?}");
    assert_eq!(after.had_token(), Some(true));
    assert_eq!(
        after.get(),
        Some((true, Code::Cancelled, Code::Cancelled)),
        "{kind:?} {fault:?}"
    );
    drop(held);
    server.shutdown().await;
}

#[test]
fn a_shielded_handler_runs_on_after_a_reset() {
    rt::test(|| async {
        for kind in Kind::ALL {
            runs_on(kind, Fault::Reset).await;
        }
    });
}

#[test]
fn a_shielded_handler_runs_on_after_its_connection_broke() {
    rt::test(|| async {
        for kind in Kind::ALL {
            runs_on(kind, Fault::Broken).await;
        }
    });
}

#[test]
fn a_shielded_handler_runs_on_past_its_deadline() {
    rt::test(|| async {
        for kind in Kind::ALL {
            runs_on(kind, Fault::Deadline).await;
        }
    });
}

/// Without the shield, the same handler is dropped where it waits, as it
/// always was, and its call has no token.
#[test]
fn an_unshielded_handler_is_dropped_as_before() {
    rt::test(|| async {
        for fault in [Fault::Reset, Fault::Broken, Fault::Deadline] {
            for kind in Kind::ALL {
                let (seen, after) = (Seen::default(), After::default());
                let service = handler(&seen, kind, &now(), &after);
                let server = start(service, Server::builder()).await;
                let held = call_and_go(client(server.addr).await, &seen, kind, fault).await;
                assert_eq!(seen.ended().await, End::Cancelled, "{kind:?} {fault:?}");
                assert_eq!(after.had_token(), Some(false));
                assert_eq!(after.get(), None);
                drop(held);
                server.shutdown().await;
            }
        }
    });
}

/// The shutdown of a server whose shielded handler runs on after its
/// connection broke waits for the handler to end.
#[test]
fn a_shutdown_waits_for_a_shielded_handler() {
    rt::test(|| async {
        let (seen, after, go) = (Seen::default(), After::default(), Trigger::default());
        let service = handler(&seen, Kind::Unary, &go, &after).shielded();
        let server = start(service, Server::builder()).await;
        call_and_go(client(server.addr).await, &seen, Kind::Unary, Fault::Broken).await;
        let Running { stop, serving, .. } = server;
        stop.fire();
        let mut serving = std::pin::pin!(serving);
        let early = rt::timeout(Duration::from_millis(300), serving.as_mut()).await;
        assert!(
            early.is_err(),
            "the server returned under a running handler"
        );
        assert_eq!(seen.end.get(), End::Running);
        go.fire();
        rt::timeout(Duration::from_secs(10), serving)
            .await
            .expect("the server returns once the handler ended")
            .unwrap()
            .unwrap();
        assert_eq!(seen.end.get(), End::Finished);
        assert_eq!(after.get(), Some((true, Code::Cancelled, Code::Cancelled)));
    });
}

/// Past the shutdown's grace, a shielded handler that runs on is cancelled
/// (dropped), and the server returns.
#[test]
fn a_shutdown_cancels_a_shielded_handler_after_its_grace() {
    rt::test(|| async {
        let grace = Duration::from_millis(200);
        for fault in [Fault::Reset, Fault::Broken] {
            let (seen, after, never) = (Seen::default(), After::default(), Trigger::default());
            let service = handler(&seen, Kind::Bidi, &never, &after).shielded();
            let server = start(service, Server::builder().shutdown_grace(grace)).await;
            let held = call_and_go(client(server.addr).await, &seen, Kind::Bidi, fault).await;
            let started = rt::now();
            rt::timeout(Duration::from_secs(10), server.shutdown())
                .await
                .expect("the server returns after the grace");
            assert!(started.elapsed() >= grace, "{:?}", started.elapsed());
            assert_eq!(seen.end.get(), End::Cancelled, "{fault:?}");
            assert_eq!(after.get(), None);
            drop(held);
        }
    });
}

/// Keeps the code of the status `next.run` gave it.
struct Recorder(Rc<RefCell<Option<Code>>>);

impl Interceptor for Recorder {
    async fn call(&self, call: Call, next: Next<'_>) -> Status {
        let status = next.run(call).await;
        *self.0.borrow_mut() = Some(status.code());
        status
    }
}

/// A server's interceptor is part of the handler's future: around a
/// shielded service it runs on with the handler past the deadline, and
/// `next.run` gives it the handler's status.
#[test]
fn a_servers_interceptor_runs_on_with_a_shielded_handler() {
    rt::test(|| async {
        let (seen, after) = (Seen::default(), After::default());
        let ran = Rc::new(RefCell::new(None));
        let service = handler(&seen, Kind::Unary, &now(), &after).shielded();
        let server = Server::builder().interceptor(Recorder(ran.clone()));
        let server = start(service, server).await;
        let held = call_and_go(
            client(server.addr).await,
            &seen,
            Kind::Unary,
            Fault::Deadline,
        )
        .await;
        assert_eq!(seen.ended().await, End::Finished);
        assert_eq!(*ran.borrow(), Some(Code::Ok), "the handler's status");
        drop(held);
        server.shutdown().await;
    });
}

/// A shielded handler running on after a reset still takes its place
/// under the slot's concurrency limit: a new call is shed until it ends.
#[test]
fn a_shielded_handler_counts_against_the_concurrency_limit() {
    rt::test(|| async {
        let (seen, after, go) = (Seen::default(), After::default(), Trigger::default());
        let service = handler(&seen, Kind::Unary, &go, &after).shielded();
        let limit = LoadShed::new().concurrency_limit(1);
        let server = start(service, Server::builder().load_shed(limit)).await;
        let first = client(server.addr).await;
        let held = call_and_go(first, &seen, Kind::Unary, Fault::Reset).await;
        let mut other = connect(server.addr).await;
        let shed = call(&mut other, request(&path("x"), &[]), framed(b"next")).await;
        assert_eq!(shed.code(), Code::ResourceExhausted);
        go.fire();
        assert_eq!(seen.ended().await, End::Finished);
        // The handler ended: the next call runs.
        let again = call_and_go(client(server.addr).await, &seen, Kind::Unary, Fault::Reset).await;
        assert_eq!(seen.ended().await, End::Finished);
        assert_eq!(seen.calls.get(), 2);
        drop((held, again, other));
        server.shutdown().await;
    });
}

/// A shielded handler that panics after its caller has gone: with
/// `HandlerPanics::Propagate`, the server's `serve` ends with the panic, as
/// for any handler.
#[test]
fn a_panic_after_the_caller_has_gone_goes_where_handler_panics_says() {
    rt::test(|| async {
        let seen = Seen::default();
        let service = {
            let seen = seen.clone();
            script(move |mut call: Call| {
                let seen = seen.clone();
                let caller = call.extensions_mut().get::<CallerGone>().cloned();
                async move {
                    let first = call.requests.message().await.unwrap().unwrap();
                    seen.push(first);
                    caller.expect("a token").gone().await;
                    panic!("alone and panicking");
                }
            })
            .shielded()
        };
        let server = start(
            service,
            Server::builder().handler_panics(HandlerPanics::Propagate),
        )
        .await;
        let held = call_and_go(client(server.addr).await, &seen, Kind::Unary, Fault::Reset).await;
        let ended = rt::timeout(Duration::from_secs(10), server.serving)
            .await
            .expect("serve ends with the panic");
        assert!(ended.is_err(), "serve panics");
        drop(held);
    });
}

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(bytes = "bytes", tag = "1")]
    data: Bytes,
}

/// A shielded unary service run by `Grpc`, as a generated server runs its
/// methods: its handler waits for its caller to go, then answers `answer`,
/// whose reply meets the missing caller.
fn answers_late(seen: &Seen, answer: Result<(), Status>) -> Script {
    let seen = seen.clone();
    script(move |call: Call| {
        let guard = seen.start(&call);
        let (seen, answer) = (seen.clone(), answer.clone());
        async move {
            let handler = |request: Request<Msg>| async move {
                let caller = request.caller_gone().expect("a shielded call has a token");
                seen.push(request.into_inner().data);
                caller.gone().await;
                answer.map(|()| Response::new(Msg::default()))
            };
            let codec = ProstCodec::<Msg, Msg>::default();
            guard.finish(Grpc::new(codec).unary(call, handler).await)
        }
    })
    .shielded()
}

/// The end of a shielded handler after its caller has gone is logged, the
/// only record of it: as an error, with its code, when it fails with a
/// status of its own; as an end when it succeeded and only its reply met
/// the missing caller.
#[test]
fn the_end_of_a_shielded_handler_after_its_caller_is_logged() {
    const ERROR: &str = "a shielded handler ended with an error after its caller had gone";
    const END: &str = "a shielded handler ended after its caller had gone";
    let ((), events) = crate::events::capture(|events| {
        let events = events.clone();
        rt::test(move || {
            let events = events.clone();
            async move {
                for answer in [Err(Status::aborted("too late")), Ok(())] {
                    let seen = Seen::default();
                    let server = start(answers_late(&seen, answer), Server::builder()).await;
                    let client = client(server.addr).await;
                    let (response, mut tx) = open(&client.h2, request(&path("x"), &[])).await;
                    let first = Msg {
                        data: Bytes::from_static(b"first"),
                    };
                    tx.send_data(framed_msg(&first), true).unwrap();
                    seen.read(1).await;
                    tx.send_reset(h2::Reason::CANCEL);
                    assert_eq!(seen.ended().await, End::Finished);
                    drop((response, tx, client));
                    server.shutdown().await;
                }
                events.until_logged(&[END]).await;
            }
        })
    });
    let lines = events.lines();
    let errors: Vec<&String> = lines.iter().filter(|line| line.contains(ERROR)).collect();
    assert_eq!(errors.len(), 1, "{lines:?}");
    assert!(errors[0].contains("level=DEBUG"), "{lines:?}");
    assert!(errors[0].contains("code=Aborted"), "{lines:?}");
    assert!(errors[0].contains("too late"), "{lines:?}");
    let ends = lines.iter().filter(|line| line.contains(END)).count();
    assert_eq!(ends, 1, "the success is an end, not an error: {lines:?}");
}

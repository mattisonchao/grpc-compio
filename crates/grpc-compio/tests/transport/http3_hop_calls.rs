//! Calls that cross the HTTP/3 core-routing hop: the accepting core keeps the
//! QUIC stream and relays it to the owner core (`server::relay`). Streaming
//! both ways, messages far past the relay's bound and the stream windows,
//! cancellation, deadlines and error statuses with their trailers all come
//! through the relay as they would on a local call.
//!
//! Each core serves on its own UDP port, so a test picks the accepting core
//! by the port it dials: every call here arrives on core 0 and is owned by
//! core 1. On compio only: the deterministic runtime has no UDP (the relay's
//! own tests, in `src/server/relay/tests.rs`, run under both).

#![cfg(not(compio_sim))]

use crate::certs;
use crate::common::placements::{HashPlacement, shard_router};

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::routing::Core;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::transport::ClientTlsConfig;
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// Who answered: `core/thread`.
    #[prost(string, tag = "1")]
    text: String,
    #[prost(int64, tag = "2")]
    value: i64,
    #[prost(bytes = "vec", tag = "3")]
    pad: Vec<u8>,
}

fn msg(value: i64) -> Msg {
    Msg {
        value,
        ..Msg::default()
    }
}

type Codec = ProstCodec<Msg, Msg>;

/// The largest message either side takes here.
const LIMIT: usize = 16 << 20;

/// `len` bytes in a pattern seeded by `seed`, so a lost, repeated or
/// reordered piece shows.
fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i % 251) as u8 ^ seed.wrapping_add((i / 251) as u8))
        .collect()
}

/// Trailers with an ASCII and a binary entry.
fn trailers(tag: &'static str) -> MetadataMap {
    let mut trailers = MetadataMap::new();
    trailers.insert("x-tail", MetadataValue::from_static(tag));
    trailers.insert_bin("x-tail-bin", MetadataValue::from_bytes(&[0, 1, 0xfe, 0xff]));
    trailers
}

fn assert_trailers(trailers: &MetadataMap, tag: &str) {
    assert_eq!(trailers.get("x-tail").unwrap(), tag);
    assert_eq!(
        trailers.get_bin("x-tail-bin").unwrap().to_bytes().unwrap(),
        &[0, 1, 0xfe, 0xff][..]
    );
}

/// The answering core and thread.
fn who(core: u32) -> String {
    let thread = std::thread::current().name().unwrap_or("?").to_owned();
    format!("{core}/{thread}")
}

/// Checks a `core/thread` answer came from `core`, on its own thread.
fn assert_from(text: &str, core: u32) {
    assert_eq!(text, format!("{core}/core-{core}"), "answered by {text}");
}

/// The owner core a response names, if any.
fn hint(metadata: &MetadataMap) -> Option<u32> {
    let value = metadata.get("compio-owner-core")?;
    Some(value.to_str().unwrap().parse().unwrap())
}

/// What the handlers on every core report back to the test.
#[derive(Default)]
struct Probe {
    /// Every call an observer saw end: the core, the method and the code.
    ended: Mutex<Vec<(u32, String, Code)>>,
    /// Handlers of `Sleep` that were dropped before they finished.
    sleepers_dropped: AtomicU32,
    /// The deadline `Deadline` saw, as the time left when it ran, and on
    /// which core.
    deadline: Mutex<Option<(u32, Option<Duration>)>>,
}

/// Counts a `Sleep` handler dropped before it finished: its call was
/// cancelled.
struct Sleeper(Arc<Probe>);

impl Drop for Sleeper {
    fn drop(&mut self) {
        self.0.sleepers_dropped.fetch_add(1, Ordering::SeqCst);
    }
}

/// The test service, built on each core; every answer names that core.
struct Shard {
    core: u32,
    probe: Arc<Probe>,
}

impl NamedService for Shard {
    const NAME: &'static str = "test.Shard";
}

impl Service for Shard {
    async fn call(&self, call: Call) -> Status {
        let core = self.core;
        let mut grpc = Grpc::new(Codec::default())
            .max_decoding_message_size(LIMIT)
            .max_encoding_message_size(LIMIT);
        match call.path() {
            "/test.Shard/Where" => {
                grpc.unary(call, move |_req| async move {
                    Ok(Response::new(Msg {
                        text: who(core),
                        ..Msg::default()
                    }))
                })
                .await
            }
            // `value` messages, each naming the core, then trailers.
            "/test.Shard/Count" => {
                grpc.server_streaming(call, move |req| async move {
                    let n = req.into_inner().value;
                    let items = (0..n).map(move |i| {
                        Ok(Msg {
                            text: who(core),
                            value: i,
                            pad: pattern(100, i as u8),
                        })
                    });
                    let mut resp = Response::new(futures_util::stream::iter(items));
                    resp.set_trailers(trailers("count"));
                    Ok(resp)
                })
                .await
            }
            // The sum of the values and the bytes of padding, then trailers.
            "/test.Shard/Sum" => {
                grpc.client_streaming(call, move |req| async move {
                    let mut s: Streaming<Msg> = req.into_inner();
                    let (mut sum, mut seen) = (0, Vec::new());
                    while let Some(m) = s.message().await? {
                        sum += m.value;
                        seen.push(m.pad == pattern(m.pad.len(), m.value as u8));
                    }
                    let intact = seen.iter().all(|&ok| ok);
                    let mut resp = Response::new(Msg {
                        text: who(core),
                        value: sum,
                        pad: vec![u8::from(intact); seen.len()],
                    });
                    resp.set_trailers(trailers("sum"));
                    Ok(resp)
                })
                .await
            }
            // Each message back as it arrives, naming the core; an `Ok`
            // status with trailers ends the stream.
            "/test.Shard/Echo" => {
                grpc.streaming(call, move |req| async move {
                    let s: Streaming<Msg> = req.into_inner();
                    let end = Status::with_metadata(Code::Ok, "", trailers("echo"));
                    let echoes = s
                        .map(move |m| {
                            m.map(|m| Msg {
                                text: who(core),
                                ..m
                            })
                        })
                        .chain(futures_util::stream::iter([Err(end)]));
                    Ok(Response::new(echoes))
                })
                .await
            }
            // Checks the request's padding is the pattern seeded by its
            // value, and answers with `value` bytes of the pattern seeded
            // by its length.
            "/test.Shard/Big" => {
                grpc.unary(call, move |req| async move {
                    let m = req.into_inner();
                    let len = m.pad.len();
                    if m.pad != pattern(len, m.value as u8) {
                        return Err(Status::data_loss(format!("{len} bytes, not the pattern")));
                    }
                    Ok(Response::new(Msg {
                        text: who(core),
                        value: len as i64,
                        pad: pattern(m.value as usize, len as u8),
                    }))
                })
                .await
            }
            // Never answers: only a cancel or the deadline ends it.
            "/test.Shard/Sleep" => {
                let probe = self.probe.clone();
                grpc.unary(call, move |_req| async move {
                    let _sleeper = Sleeper(probe);
                    rt::sleep(Duration::from_secs(3600)).await;
                    Ok(Response::new(msg(0)))
                })
                .await
            }
            // A message every few milliseconds, until cancelled.
            "/test.Shard/Ticks" => {
                grpc.server_streaming(call, move |_req| async move {
                    let ticks = futures_util::stream::unfold(0, move |i| async move {
                        rt::sleep(Duration::from_millis(5)).await;
                        Some((
                            Ok(Msg {
                                text: who(core),
                                value: i,
                                pad: Vec::new(),
                            }),
                            i + 1,
                        ))
                    });
                    Ok(Response::new(Box::pin(ticks)))
                })
                .await
            }
            // Reports the deadline the handler sees.
            "/test.Shard/Deadline" => {
                let probe = self.probe.clone();
                grpc.unary(call, move |req| async move {
                    let left = req
                        .deadline()
                        .map(|deadline| deadline.saturating_duration_since(rt::now()));
                    *probe.deadline.lock().unwrap() = Some((core, left));
                    Ok(Response::new(Msg {
                        text: who(core),
                        ..Msg::default()
                    }))
                })
                .await
            }
            // Fails at once (Trailers-Only) with a message that needs
            // percent-encoding, details and custom metadata.
            "/test.Shard/Fail" => {
                let mut metadata = trailers("fail");
                metadata.insert("x-core", core.to_string().parse().unwrap());
                Status::with_details_and_metadata(
                    Code::ResourceExhausted,
                    format!("core {core}: 100% full \u{2014} retry"),
                    Bytes::from_static(&[8, 0, 0xff, 7]),
                    metadata,
                )
            }
            // Two messages, then an error with metadata: the error's
            // trailers, not the response's, end the stream.
            "/test.Shard/FailStream" => {
                grpc.server_streaming(call, move |_req| async move {
                    let mut end = Status::aborted(format!("stopped on {core}"));
                    end.metadata_mut()
                        .insert("x-why", MetadataValue::from_static("because"));
                    end.metadata_mut()
                        .insert_bin("x-why-bin", MetadataValue::from_bytes(&[0xca, 0xfe]));
                    let items = [Ok(msg(1)), Ok(msg(2)), Err(end)];
                    let mut resp = Response::new(futures_util::stream::iter(items));
                    resp.set_trailers(trailers("dropped"));
                    Ok(resp)
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// Records every call's end on its core.
struct Recorder {
    core: u32,
    probe: Arc<Probe>,
}

struct Span {
    core: u32,
    method: String,
    probe: Arc<Probe>,
}

impl CallObserver for Recorder {
    type Span = Span;
    fn on_start(&self, call: &CallInfo<'_>) -> Span {
        Span {
            core: self.core,
            method: call.path().to_owned(),
            probe: self.probe.clone(),
        }
    }
}

impl CallSpan for Span {
    fn on_end(self, status: &Status, _elapsed: Duration) {
        self.probe
            .ended
            .lock()
            .unwrap()
            .push((self.core, self.method, status.code()));
    }
}

/// `n` cores on threads, each serving HTTP/3 on its own UDP port.
struct Cluster {
    addrs: Vec<SocketAddr>,
    client_tls: ClientTlsConfig,
    probe: Arc<Probe>,
    /// Each core's stop signal.
    stops: Vec<Arc<AtomicBool>>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl Cluster {
    fn start(n: u32, configure: fn(Server) -> Server) -> Cluster {
        let pki = certs::Pki::new();
        let probe = Arc::new(Probe::default());
        let stops: Vec<_> = (0..n).map(|_| Arc::new(AtomicBool::new(false))).collect();
        let (tx, rx) = std::sync::mpsc::channel();
        let threads = Core::group(n)
            .map(|routed| {
                let core = routed.id().get();
                let stop = stops[core as usize].clone();
                let (tx, probe) = (tx.clone(), probe.clone());
                let server_tls = pki.server();
                std::thread::Builder::new()
                    .name(format!("core-{core}"))
                    .spawn(move || {
                        rt::block_on(async move {
                            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
                            tx.send((core, socket.local_addr().unwrap())).unwrap();
                            let mut server = configure(Server::builder())
                                .tls_config(server_tls)
                                .unwrap()
                                .observer(Recorder {
                                    core,
                                    probe: probe.clone(),
                                })
                                .core(&routed)
                                .route_by(HashPlacement::new(n), shard_router);
                            let stopped = async {
                                while !stop.load(Ordering::Relaxed) {
                                    rt::sleep(Duration::from_millis(5)).await;
                                }
                            };
                            server
                                .add_service(Shard { core, probe })
                                .serve_http3_with_socket(socket, stopped)
                                .await
                                .unwrap();
                        });
                    })
                    .unwrap()
            })
            .collect();
        let mut addrs = vec![None; n as usize];
        for _ in 0..n {
            let (core, addr) = rx.recv().unwrap();
            addrs[core as usize] = Some(addr);
        }
        Cluster {
            addrs: addrs.into_iter().map(Option::unwrap).collect(),
            client_tls: pki.client(),
            probe,
            stops,
            threads,
        }
    }

    /// A client of core `core`, taking messages up to [`LIMIT`].
    fn client(&self, core: u32) -> Client<Channel> {
        let endpoint = Endpoint::from_shared(format!("https://{}", self.addrs[core as usize]))
            .unwrap()
            .http3(true)
            .tls_config(self.client_tls.clone())
            .unwrap();
        Client::new(endpoint.connect_lazy())
            .max_decoding_message_size(LIMIT)
            .max_encoding_message_size(LIMIT)
    }

    /// The calls to `method` the observers saw end.
    fn ended(&self, method: &str) -> Vec<(u32, Code)> {
        self.probe
            .ended
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, m, _)| m == method)
            .map(|&(core, _, code)| (core, code))
            .collect()
    }

    /// Waits until `count` calls to `method` have ended.
    async fn settled(&self, method: &str, count: usize) -> Vec<(u32, Code)> {
        rt::timeout(Duration::from_secs(10), async {
            loop {
                let ended = self.ended(method);
                if ended.len() >= count {
                    return ended;
                }
                rt::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{method}: {count} calls did not end"))
    }

    fn stop(self) {
        for stop in &self.stops {
            stop.store(true, Ordering::Relaxed);
        }
        for thread in self.threads {
            thread.join().unwrap();
        }
    }

    /// Stops core `core` alone, which must finish within `limit`, and how
    /// long it took. The other cores keep serving, so a call they own runs
    /// on unless its cancel reached them. It blocks the calling thread
    /// meanwhile, so a client on it can't close its connection: the core
    /// finishes only once no call is left open on that connection.
    fn stop_core_within(&self, core: u32, limit: Duration) -> Duration {
        let start = rt::now();
        self.stops[core as usize].store(true, Ordering::Relaxed);
        while !self.threads[core as usize].is_finished() {
            assert!(
                rt::now() - start < limit,
                "core {core} did not stop within {limit:?}: a call is still open"
            );
            // Blocks the thread, and the client's runtime on it, on purpose.
            std::thread::sleep(Duration::from_millis(10));
        }
        rt::now() - start
    }
}

fn keyed<T>(message: T, key: u64) -> Request<T> {
    let mut req = Request::new(message);
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    req
}

/// The key every test uses: owned by core 1, while calls arrive on core 0.
fn owned_by_1() -> u64 {
    HashPlacement::new(2).key_on(1)
}

fn plain(server: Server) -> Server {
    server
}

#[test]
fn http3_server_streaming_crosses_the_hop_and_ends_with_its_trailers() {
    let cluster = Cluster::start(2, plain);
    rt::block_on(async {
        let c = cluster.client(0);
        let resp = c
            .server_streaming(
                keyed(msg(40), owned_by_1()),
                "/test.Shard/Count",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            hint(resp.metadata()),
            Some(1),
            "first headers name the owner"
        );
        let mut s = resp.into_inner();
        let mut n = 0;
        while let Some(m) = s.message().await.unwrap() {
            assert_eq!(m.value, n);
            assert_eq!(m.pad, pattern(100, n as u8));
            assert_from(&m.text, 1);
            n += 1;
        }
        assert_eq!(n, 40);
        assert_trailers(&s.trailers().await.unwrap().unwrap(), "count");
        assert_eq!(
            cluster.settled("/test.Shard/Count", 1).await,
            [(1, Code::Ok)]
        );
        c.inner().close();
    });
    cluster.stop();
}

#[test]
fn http3_client_streaming_crosses_the_hop_and_ends_with_its_trailers() {
    let cluster = Cluster::start(2, plain);
    rt::block_on(async {
        let c = cluster.client(0);
        let input = futures_util::stream::iter((1..=30).map(|value| Msg {
            value,
            pad: pattern(1000, value as u8),
            ..Msg::default()
        }));
        let resp = c
            .client_streaming(
                keyed(input, owned_by_1()),
                "/test.Shard/Sum",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(hint(resp.metadata()), Some(1));
        assert_trailers(resp.trailers().unwrap(), "sum");
        let reply = resp.into_inner();
        assert_from(&reply.text, 1);
        assert_eq!(reply.value, 30 * 31 / 2);
        assert_eq!(reply.pad, vec![1; 30], "every message arrived intact");
        assert_eq!(cluster.settled("/test.Shard/Sum", 1).await, [(1, Code::Ok)]);
        c.inner().close();
    });
    cluster.stop();
}

/// A request stream that yields message `i` only once `i` echoes have come
/// back: each message must cross the hop both ways before the next is sent,
/// so a relay that held either direction back until the end would stall.
#[test]
fn http3_bidi_streaming_crosses_the_hop_in_lockstep_and_ends_with_its_trailers() {
    let cluster = Cluster::start(2, plain);
    rt::block_on(async {
        let c = cluster.client(0);
        let echoed = Rc::new(Cell::new(0i64));
        let waiter: Rc<Cell<Option<Waker>>> = Rc::default();
        let total = 25;
        let input = {
            let (echoed, waiter) = (echoed.clone(), waiter.clone());
            futures_util::stream::unfold(0i64, move |i| {
                let (echoed, waiter) = (echoed.clone(), waiter.clone());
                async move {
                    if i == total {
                        return None;
                    }
                    std::future::poll_fn(|cx| {
                        if echoed.get() >= i {
                            Poll::Ready(())
                        } else {
                            waiter.set(Some(cx.waker().clone()));
                            Poll::Pending
                        }
                    })
                    .await;
                    Some((msg(i), i + 1))
                }
            })
        };
        let resp = c
            .streaming(
                keyed(input, owned_by_1()),
                "/test.Shard/Echo",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(hint(resp.metadata()), Some(1));
        let mut echoes = resp.into_inner();
        let lockstep = async {
            while let Some(echo) = echoes.message().await.unwrap() {
                assert_eq!(echo.value, echoed.get());
                assert_from(&echo.text, 1);
                echoed.set(echoed.get() + 1);
                if let Some(w) = waiter.take() {
                    w.wake();
                }
            }
        };
        rt::timeout(Duration::from_secs(10), lockstep)
            .await
            .expect("the echoes stalled");
        assert_eq!(echoed.get(), total);
        assert_trailers(&echoes.trailers().await.unwrap().unwrap(), "echo");
        assert_eq!(
            cluster.settled("/test.Shard/Echo", 1).await,
            [(1, Code::Ok)]
        );
        c.inner().close();
    });
    cluster.stop();
}

/// Single messages of several MiB, far past the relay's 64 KiB response
/// bound and the stream windows (64 KiB here), both ways: they arrive
/// intact, and nothing deadlocks waiting for window or room.
#[test]
fn http3_multi_mib_messages_cross_the_hop_both_ways_intact() {
    fn small_windows(server: Server) -> Server {
        server
            .initial_stream_window_size(64 * 1024)
            .initial_connection_window_size(256 * 1024)
    }
    let cluster = Cluster::start(2, small_windows);
    rt::block_on(async {
        let c = cluster.client(0);
        let key = owned_by_1();
        let big = async {
            // 3 MiB up, 5 MiB down, in one unary call.
            let up = 3 << 20;
            let down = 5 << 20;
            let resp = c
                .unary(
                    keyed(
                        Msg {
                            value: down as i64,
                            pad: pattern(up, down as u8),
                            ..Msg::default()
                        },
                        key,
                    ),
                    "/test.Shard/Big",
                    Codec::default(),
                )
                .await
                .unwrap();
            assert_eq!(hint(resp.metadata()), Some(1));
            let reply = resp.into_inner();
            assert_from(&reply.text, 1);
            assert_eq!(reply.value, up as i64, "the owner got the whole request");
            assert_eq!(reply.pad.len(), down);
            assert!(
                reply.pad == pattern(down, up as u8),
                "the response is intact"
            );

            // Four 1 MiB messages each way on one stream, while the client
            // is still sending: both windows fill at once.
            let input = futures_util::stream::iter((0..4).map(|value| Msg {
                value,
                pad: pattern(1 << 20, value as u8),
                ..Msg::default()
            }));
            let resp = c
                .streaming(keyed(input, key), "/test.Shard/Echo", Codec::default())
                .await
                .unwrap();
            let mut echoes = resp.into_inner();
            let mut n = 0;
            while let Some(echo) = echoes.message().await.unwrap() {
                assert_eq!(echo.value, n);
                assert!(echo.pad == pattern(1 << 20, n as u8), "echo {n} is intact");
                n += 1;
            }
            assert_eq!(n, 4);
            assert_trailers(&echoes.trailers().await.unwrap().unwrap(), "echo");
        };
        rt::timeout(Duration::from_secs(30), big)
            .await
            .expect("the large messages stalled across the hop");
        assert_eq!(cluster.settled("/test.Shard/Big", 1).await, [(1, Code::Ok)]);
        assert_eq!(
            cluster.settled("/test.Shard/Echo", 1).await,
            [(1, Code::Ok)]
        );
        c.inner().close();
    });
    cluster.stop();
}

/// A client that drops a stream mid-call ends it on the owner core, CANCELLED
/// there. The relay on the accepting core ends with it: the connection
/// carries on, and the server then shuts down promptly although the client
/// keeps the connection open, so no call is left counted open.
#[test]
fn http3_client_cancel_mid_stream_reaches_the_owner_and_frees_the_relay() {
    let cluster = Cluster::start(2, plain);
    let key = owned_by_1();
    let c = rt::block_on(async {
        let c = cluster.client(0);
        let resp = c
            .server_streaming(keyed(msg(0), key), "/test.Shard/Ticks", Codec::default())
            .await
            .unwrap();
        assert_eq!(hint(resp.metadata()), Some(1));
        let mut ticks = resp.into_inner();
        for i in 0..3 {
            let tick = ticks.message().await.unwrap().unwrap();
            assert_eq!(tick.value, i);
            assert_from(&tick.text, 1);
        }
        drop(ticks);
        assert_eq!(
            cluster.settled("/test.Shard/Ticks", 1).await,
            [(1, Code::Cancelled)]
        );

        // The connection carries on.
        let reply = c
            .unary(keyed(msg(0), key), "/test.Shard/Where", Codec::default())
            .await
            .unwrap();
        assert_from(&reply.into_inner().text, 1);
        c
    });
    // The client stays connected (and, blocked here, can't close), and the
    // owner core keeps serving: the accepting core drains and stops only
    // once the relay of the cancelled call has ended.
    let took = cluster.stop_core_within(0, Duration::from_secs(10));
    assert!(
        took < Duration::from_secs(5),
        "core 0 took {took:?} to stop"
    );
    drop(c);
    cluster.stop();
}

/// A client that gives up on a unary call while the owner's handler waits
/// (its request sent whole, no response yet) ends the call on the owner:
/// the handler is dropped, and the call ends CANCELLED there.
///
/// Fails today, and not because of the hop: a call that stays on its
/// accepting core misses the cancel the same way. The client stops the
/// response side (STOP_SENDING, H3_REQUEST_CANCELLED); its request side has
/// already finished. The server's `H3ServerStream::poll_reset`
/// (`src/server/http3/stream.rs`) sees a reset only when the connection
/// ends, a send in flight fails, or a read ahead over the window fails; with
/// the request ended and nothing being sent, none of these happens, so the
/// call (and, here, the relay) runs until its handler or deadline ends it.
#[test]
#[ignore = "HTTP/3 server misses STOP_SENDING while idle; see the comment"]
fn http3_unary_cancel_while_the_owner_waits_reaches_the_owner() {
    let cluster = Cluster::start(2, plain);
    let key = owned_by_1();
    rt::block_on(async {
        let c = cluster.client(0);
        c.inner().ready().await.unwrap();
        let call = c.unary(keyed(msg(0), key), "/test.Shard/Sleep", Codec::default());
        assert!(rt::timeout(Duration::from_millis(200), call).await.is_err());
        assert_eq!(
            cluster.settled("/test.Shard/Sleep", 1).await,
            [(1, Code::Cancelled)]
        );
        assert_eq!(cluster.probe.sleepers_dropped.load(Ordering::SeqCst), 1);
        c.inner().close();
    });
    cluster.stop();
}

/// The client's `grpc-timeout` reaches the owner core's handler, and a call
/// that outlives it ends DEADLINE_EXCEEDED for the client, with the owner's
/// handler dropped.
#[test]
fn http3_deadline_crosses_the_hop_and_expires_on_the_owner() {
    let cluster = Cluster::start(2, plain);
    let key = owned_by_1();
    rt::block_on(async {
        let c = cluster.client(0);
        // Connect first: the deadline is about the call across the hop.
        c.inner().ready().await.unwrap();

        let mut req = keyed(msg(0), key);
        req.set_timeout(Duration::from_secs(20));
        let reply = c
            .unary(req, "/test.Shard/Deadline", Codec::default())
            .await
            .unwrap();
        assert_from(&reply.into_inner().text, 1);
        let (core, left) = cluster.probe.deadline.lock().unwrap().take().unwrap();
        assert_eq!(core, 1);
        let left = left.expect("the owner's handler sees the deadline");
        assert!(
            left > Duration::from_secs(10) && left <= Duration::from_secs(20),
            "{left:?} left"
        );

        let mut req = keyed(msg(0), key);
        req.set_timeout(Duration::from_millis(100));
        let start = rt::now();
        let err = c
            .unary(req, "/test.Shard/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded, "{err:?}");
        assert!(rt::now() - start < Duration::from_secs(5));
        let ended = cluster.settled("/test.Shard/Sleep", 1).await;
        assert_eq!(ended.len(), 1);
        assert_eq!(ended[0].0, 1, "ended on the owner core");
        assert!(
            matches!(ended[0].1, Code::DeadlineExceeded | Code::Cancelled),
            "{ended:?}"
        );
        assert_eq!(cluster.probe.sleepers_dropped.load(Ordering::SeqCst), 1);
        c.inner().close();
    });
    cluster.stop();
}

/// The owner's error statuses come back through the relay intact: code,
/// a message that needs percent-encoding, details and custom trailing
/// metadata, both Trailers-Only and after messages.
#[test]
fn http3_error_statuses_and_trailers_from_the_owner_cross_the_hop_intact() {
    let cluster = Cluster::start(2, plain);
    let key = owned_by_1();
    rt::block_on(async {
        let c = cluster.client(0);
        let err = c
            .unary(keyed(msg(0), key), "/test.Shard/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert_eq!(err.message(), "core 1: 100% full \u{2014} retry");
        assert_eq!(err.details(), &[8, 0, 0xff, 7]);
        assert_trailers(err.metadata(), "fail");
        assert_eq!(err.metadata().get("x-core").unwrap(), "1");
        assert_eq!(
            hint(err.metadata()),
            Some(1),
            "Trailers-Only names the owner"
        );

        let resp = c
            .server_streaming(
                keyed(msg(0), key),
                "/test.Shard/FailStream",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(hint(resp.metadata()), Some(1));
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 1);
        assert_eq!(s.message().await.unwrap().unwrap().value, 2);
        let err = s.message().await.unwrap_err();
        assert_eq!(err.code(), Code::Aborted);
        assert_eq!(err.message(), "stopped on 1");
        assert_eq!(err.metadata().get("x-why").unwrap(), "because");
        assert_eq!(
            err.metadata()
                .get_bin("x-why-bin")
                .unwrap()
                .to_bytes()
                .unwrap(),
            &[0xca, 0xfe][..]
        );
        assert!(
            err.metadata().get("x-tail").is_none(),
            "the response's trailers give way to the error's"
        );
        assert_eq!(
            cluster.settled("/test.Shard/FailStream", 1).await,
            [(1, Code::Aborted)]
        );
        c.inner().close();
    });
    cluster.stop();
}

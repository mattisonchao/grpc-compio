//! Calls that cross the HTTP/3 slot-routing hop: the accepting slot keeps the
//! QUIC stream and relays it to the owner slot (`server::relay`). Streaming
//! both ways, messages far past the relay's bound and the stream windows,
//! cancellation, deadlines and error statuses with their trailers all come
//! through the relay as they would on a local call.
//!
//! Each slot serves on its own UDP port, so a test picks the accepting slot
//! by the port it dials: every call here arrives on slot 0 and is owned by
//! slot 1. On compio only: the deterministic runtime has no UDP (the relay's
//! own tests, in `src/server/relay/tests.rs`, run under both).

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
use grpc_compio::routing::Slot;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::transport::ClientTlsConfig;
use grpc_compio::{Code, Request, Response, Status};

mod ends;
mod streams;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// Who answered: `slot/thread`.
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

/// The answering slot and thread.
fn who(slot: u32) -> String {
    let thread = std::thread::current().name().unwrap_or("?").to_owned();
    format!("{slot}/{thread}")
}

/// Checks a `slot/thread` answer came from `slot`, on its own thread.
fn assert_from(text: &str, slot: u32) {
    assert_eq!(text, format!("{slot}/slot-{slot}"), "answered by {text}");
}

/// The owner slot a response names, if any.
fn hint(metadata: &MetadataMap) -> Option<u32> {
    let value = metadata.get("compio-owner-slot")?;
    Some(value.to_str().unwrap().parse().unwrap())
}

/// What the handlers on every slot report back to the test.
#[derive(Default)]
struct Probe {
    /// Every call an observer saw end: the slot, the method and the code.
    ended: Mutex<Vec<(u32, String, Code)>>,
    /// Handlers of `Sleep` that were dropped before they finished.
    sleepers_dropped: AtomicU32,
    /// The deadline `Deadline` saw, as the time left when it ran, and on
    /// which slot.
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

/// The test service, built on each slot; every answer names that slot.
struct Shard {
    slot: u32,
    probe: Arc<Probe>,
}

impl NamedService for Shard {
    const NAME: &'static str = "test.Shard";
}

impl Service for Shard {
    async fn call(&self, call: Call) -> Status {
        let slot = self.slot;
        let mut grpc = Grpc::new(Codec::default())
            .max_decoding_message_size(LIMIT)
            .max_encoding_message_size(LIMIT);
        match call.path() {
            "/test.Shard/Where" => {
                grpc.unary(call, move |_req| async move {
                    Ok(Response::new(Msg {
                        text: who(slot),
                        ..Msg::default()
                    }))
                })
                .await
            }
            // `value` messages, each naming the slot, then trailers.
            "/test.Shard/Count" => {
                grpc.server_streaming(call, move |req| async move {
                    let n = req.into_inner().value;
                    let items = (0..n).map(move |i| {
                        Ok(Msg {
                            text: who(slot),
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
                        text: who(slot),
                        value: sum,
                        pad: vec![u8::from(intact); seen.len()],
                    });
                    resp.set_trailers(trailers("sum"));
                    Ok(resp)
                })
                .await
            }
            // Each message back as it arrives, naming the slot; an `Ok`
            // status with trailers ends the stream.
            "/test.Shard/Echo" => {
                grpc.streaming(call, move |req| async move {
                    let s: Streaming<Msg> = req.into_inner();
                    let end = Status::with_metadata(Code::Ok, "", trailers("echo"));
                    let echoes = s
                        .map(move |m| {
                            m.map(|m| Msg {
                                text: who(slot),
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
                        text: who(slot),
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
                                text: who(slot),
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
                    *probe.deadline.lock().unwrap() = Some((slot, left));
                    Ok(Response::new(Msg {
                        text: who(slot),
                        ..Msg::default()
                    }))
                })
                .await
            }
            // Fails at once (Trailers-Only) with a message that needs
            // percent-encoding, details and custom metadata.
            "/test.Shard/Fail" => {
                let mut metadata = trailers("fail");
                metadata.insert("x-slot", slot.to_string().parse().unwrap());
                Status::with_details_and_metadata(
                    Code::ResourceExhausted,
                    format!("slot {slot}: 100% full \u{2014} retry"),
                    Bytes::from_static(&[8, 0, 0xff, 7]),
                    metadata,
                )
            }
            // Two messages, then an error with metadata: the error's
            // trailers, not the response's, end the stream.
            "/test.Shard/FailStream" => {
                grpc.server_streaming(call, move |_req| async move {
                    let mut end = Status::aborted(format!("stopped on {slot}"));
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

/// Records every call's end on its slot.
struct Recorder {
    slot: u32,
    probe: Arc<Probe>,
}

struct Span {
    slot: u32,
    method: String,
    probe: Arc<Probe>,
}

impl CallObserver for Recorder {
    type Span = Span;
    fn on_start(&self, call: &CallInfo<'_>) -> Span {
        Span {
            slot: self.slot,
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
            .push((self.slot, self.method, status.code()));
    }
}

/// `n` slots on threads, each serving HTTP/3 on its own UDP port.
struct Cluster {
    addrs: Vec<SocketAddr>,
    client_tls: ClientTlsConfig,
    probe: Arc<Probe>,
    /// Each slot's stop signal.
    stops: Vec<Arc<AtomicBool>>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl Cluster {
    fn start(n: u32, configure: fn(Server) -> Server) -> Cluster {
        let pki = certs::Pki::new();
        let probe = Arc::new(Probe::default());
        let stops: Vec<_> = (0..n).map(|_| Arc::new(AtomicBool::new(false))).collect();
        let (tx, rx) = std::sync::mpsc::channel();
        let threads = Slot::group(n)
            .map(|routed| {
                let slot = routed.id().get();
                let stop = stops[slot as usize].clone();
                let (tx, probe) = (tx.clone(), probe.clone());
                let server_tls = pki.server();
                std::thread::Builder::new()
                    .name(format!("slot-{slot}"))
                    .spawn(move || {
                        rt::block_on(async move {
                            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
                            tx.send((slot, socket.local_addr().unwrap())).unwrap();
                            let mut server = configure(Server::builder())
                                .tls_config(server_tls)
                                .unwrap()
                                .observer(Recorder {
                                    slot,
                                    probe: probe.clone(),
                                })
                                .slot(&routed)
                                .route_by(HashPlacement::new(n), shard_router);
                            let stopped = async {
                                while !stop.load(Ordering::Relaxed) {
                                    rt::sleep(Duration::from_millis(5)).await;
                                }
                            };
                            server
                                .add_service(Shard { slot, probe })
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
            let (slot, addr) = rx.recv().unwrap();
            addrs[slot as usize] = Some(addr);
        }
        Cluster {
            addrs: addrs.into_iter().map(Option::unwrap).collect(),
            client_tls: pki.client(),
            probe,
            stops,
            threads,
        }
    }

    /// A client of slot `slot`, taking messages up to [`LIMIT`].
    fn client(&self, slot: u32) -> Client<Channel> {
        let endpoint = Endpoint::from_shared(format!("https://{}", self.addrs[slot as usize]))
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
            .map(|&(slot, _, code)| (slot, code))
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

    /// Stops slot `slot` alone, which must finish within `limit`, and how
    /// long it took. The other slots keep serving, so a call they own runs
    /// on unless its cancel reached them. It blocks the calling thread
    /// meanwhile, so a client on it can't close its connection: the slot
    /// finishes only once no call is left open on that connection.
    fn stop_slot_within(&self, slot: u32, limit: Duration) -> Duration {
        let start = rt::now();
        self.stops[slot as usize].store(true, Ordering::Relaxed);
        while !self.threads[slot as usize].is_finished() {
            assert!(
                rt::now() - start < limit,
                "slot {slot} did not stop within {limit:?}: a call is still open"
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

/// The key every test uses: owned by slot 1, while calls arrive on slot 0.
fn owned_by_1() -> u64 {
    HashPlacement::new(2).key_on(1)
}

fn plain(server: Server) -> Server {
    server
}

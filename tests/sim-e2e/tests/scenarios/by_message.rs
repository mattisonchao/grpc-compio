//! Routing by the request message (`Route::ReadMessage`) while keys move
//! between slots: every call names its key only in its first message, the
//! accepting slot reads it, and the call runs on the slot that owns the
//! key, through fences, hand-offs and bounces. Every call runs once, on a
//! slot that owned its key while the call was in flight, and its handler
//! reads every message intact, also those past the stream window.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use compio_sim::machine;
use compio_sim::process;
use futures_util::StreamExt;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, SlotId};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service, Slots};
use grpc_compio::{Request, Response, Status};
use prost::Message;

/// The server's slots.
const SLOTS: u32 = 4;

/// The server's port.
const PORT: u16 = 80;

/// The keys the calls are for.
const KEYS: u64 = 6;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The call's key: only in its first message.
    #[prost(uint64, tag = "1")]
    key: u64,
    /// Which call this is.
    #[prost(uint64, tag = "2")]
    call: u64,
    #[prost(bytes = "vec", tag = "3")]
    payload: Vec<u8>,
    /// A checksum of `payload`, or in an answer the slot that ran the call.
    #[prost(uint64, tag = "4")]
    check: u64,
}

type Codec = ProstCodec<Msg, Msg>;

/// A checksum of `payload`.
fn checksum(payload: &[u8]) -> u64 {
    payload.iter().fold(0xcbf2_9ce4_8422_2325, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3)
    })
}

/// A message for `call` and `key` with a payload of `len` bytes.
fn message(call: u64, key: u64, len: usize) -> Msg {
    let payload: Vec<u8> = (0..len).map(|i| (i as u64 ^ call) as u8).collect();
    Msg {
        key,
        call,
        check: checksum(&payload),
        payload,
    }
}

/// The key is the first message's.
fn by_message(req: &RouteRequest<'_>) -> Route {
    match req.message() {
        None => Route::ReadMessage,
        Some(_) if req.message_missing() => Route::Here,
        Some(bytes) => match Msg::decode(bytes) {
            Ok(m) => Route::Key(RouteKey::from(m.key)),
            Err(_) => Route::Reject(Status::invalid_argument("not a Msg")),
        },
    }
}

/// Where each key lives, and since when: the moves are fenced (lookups
/// miss while a key moves, and those calls wait in `resolve`).
#[derive(Default)]
struct Table {
    /// Each key's owners, with the time each took it over.
    owners: HashMap<u64, Vec<(Instant, u32)>>,
    /// The keys being moved.
    moving: Vec<u64>,
}

impl Table {
    fn new() -> Self {
        let now = rt::now();
        Table {
            owners: (0..KEYS)
                .map(|k| (k, vec![(now, (k % u64::from(SLOTS)) as u32)]))
                .collect(),
            moving: Vec::new(),
        }
    }

    fn owner(&self, key: u64) -> Option<u32> {
        if self.moving.contains(&key) {
            return None;
        }
        self.owners.get(&key)?.last().map(|&(_, slot)| slot)
    }

    /// Whether `slot` owned `key` at some time in `from..=to`.
    fn owned(&self, key: u64, slot: u32, from: Instant, to: Instant) -> bool {
        let owners = &self.owners[&key];
        owners.iter().enumerate().any(|(i, &(since, owner))| {
            let until = owners.get(i + 1).map(|&(next, _)| next);
            owner == slot && since <= to && until.is_none_or(|until| until >= from)
        })
    }
}

type Shared = Arc<Mutex<Table>>;

#[derive(Clone)]
struct Moving(Shared);

impl Placement for Moving {
    fn lookup(&self, key: RouteKey) -> Lookup {
        match self.0.lock().unwrap().owner(key.get()) {
            Some(slot) => Lookup::Slot(SlotId::new(slot)),
            None => Lookup::Miss,
        }
    }

    fn resolve(
        &self,
        key: RouteKey,
        _req: &RouteRequest<'_>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<SlotId>>>> {
        let table = self.0.clone();
        Box::pin(async move {
            loop {
                if let Some(slot) = table.lock().unwrap().owner(key.get()) {
                    return Some(SlotId::new(slot));
                }
                rt::sleep(Duration::from_millis(1)).await;
            }
        })
    }
}

/// What the handlers saw: each call, and the slot that ran it.
type Ran = Arc<Mutex<Vec<(u64, u32)>>>;

/// Checks every message, and answers with the slot it ran on.
struct Check {
    slot: u32,
    ran: Ran,
}

impl NamedService for Check {
    const NAME: &'static str = "test.Check";
}

fn intact(m: &Msg) -> Result<(), Status> {
    if checksum(&m.payload) == m.check {
        Ok(())
    } else {
        Err(Status::data_loss(format!(
            "call {}: a message arrived broken",
            m.call
        )))
    }
}

impl Service for Check {
    async fn call(&self, call: Call) -> Status {
        let (slot, ran) = (self.slot, self.ran.clone());
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Check/One" => {
                grpc.unary(call, move |req: Request<Msg>| async move {
                    let m = req.into_inner();
                    intact(&m)?;
                    ran.lock().unwrap().push((m.call, slot));
                    Ok(Response::new(Msg {
                        check: u64::from(slot),
                        ..m
                    }))
                })
                .await
            }
            "/test.Check/Many" => {
                grpc.client_streaming(call, move |req: Request<Streaming<Msg>>| async move {
                    let mut messages = req.into_inner();
                    let first = messages
                        .message()
                        .await?
                        .ok_or_else(|| Status::invalid_argument("no first message"))?;
                    intact(&first)?;
                    ran.lock().unwrap().push((first.call, slot));
                    let mut count = 1;
                    while let Some(m) = messages.message().await? {
                        intact(&m)?;
                        count += 1;
                    }
                    Ok(Response::new(Msg {
                        key: count,
                        call: first.call,
                        payload: Vec::new(),
                        check: u64::from(slot),
                    }))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// Starts the server on its own machine; moves a random key every few
/// milliseconds, each move fenced for a moment.
fn start_server(table: &Shared, ran: &Ran) -> SocketAddr {
    let dc = machine::add_datacenter();
    let host = machine::add("routed", dc);
    let (table, ran) = (table.clone(), ran.clone());
    process::Builder::new("routed")
        .machine(host)
        .cores(SLOTS as usize)
        .spawn(move || {
            let (table, ran) = (table.clone(), ran.clone());
            async move {
                let addr = SocketAddr::from(([0, 0, 0, 0], PORT));
                let placement = Moving(table.clone());
                let slots = Slots::new("routed", SLOTS as usize)
                    .add_server(move |slot| {
                        Server::builder()
                            .listen(addr)
                            .initial_stream_window_size(64 * 1024)
                            .route_by(placement.clone(), by_message)
                            .add_service(Check {
                                slot: slot.id().get(),
                                ran: ran.clone(),
                            })
                    })
                    .serve();
                slots.ready().await.unwrap();
                rt::spawn(move_keys(table)).detach();
                slots.await.unwrap();
            }
        });
    SocketAddr::new(host.ip(), PORT)
}

/// Moves keys, fenced, for as long as the server runs.
async fn move_keys(table: Shared) {
    loop {
        rt::sleep(Duration::from_millis(compio_sim::rand::range(1..6))).await;
        let key = compio_sim::rand::below(KEYS);
        table.lock().unwrap().moving.push(key);
        rt::sleep(Duration::from_millis(compio_sim::rand::range(0..4))).await;
        let to = compio_sim::rand::below(u64::from(SLOTS)) as u32;
        let mut table = table.lock().unwrap();
        table.moving.retain(|&k| k != key);
        let now = rt::now();
        table.owners.get_mut(&key).unwrap().push((now, to));
    }
}

/// One call: unary or a stream of messages, some past the stream window.
/// The call, its key, the slot that ran it, and when it was in flight.
async fn one_call(
    client: &Client<grpc_compio::client::Channel>,
    call: u64,
) -> (u64, u64, u32, Instant, Instant) {
    let key = compio_sim::rand::below(KEYS);
    let len = if compio_sim::rand::chance(0.2) {
        compio_sim::rand::range(64 * 1024..200 * 1024)
    } else {
        compio_sim::rand::range(0..64)
    } as usize;
    let start = rt::now();
    let slot = if compio_sim::rand::chance(0.5) {
        let reply = client
            .unary(
                Request::new(message(call, key, len)),
                "/test.Check/One",
                Codec::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.call, call);
        assert_eq!(reply.payload.len(), len, "the message came back intact");
        reply.check as u32
    } else {
        let count = compio_sim::rand::range(1..4);
        let messages = (0..count).map(move |i| message(call, key, if i == 0 { len } else { 100 }));
        let reply = client
            .client_streaming(
                Request::new(futures_util::stream::iter(messages)),
                "/test.Check/Many",
                Codec::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.key, count, "every message arrived");
        reply.check as u32
    };
    (call, key, slot, start, rt::now())
}

/// A call that never sends its first message: it holds only itself, and
/// ends at its deadline without running.
async fn silent_call(client: &Client<grpc_compio::client::Channel>) {
    let mut req = Request::new(futures_util::stream::pending::<Msg>());
    req.set_timeout(Duration::from_millis(compio_sim::rand::range(5..50)));
    let err = client
        .client_streaming(req, "/test.Check/Many", Codec::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), grpc_compio::Code::DeadlineExceeded);
}

#[test]
fn calls_keyed_by_their_message_run_once_on_an_owner_while_keys_move() {
    rt::test(|| async {
        let table: Shared = Arc::new(Mutex::new(Table::new()));
        let ran = Ran::default();
        let addr = start_server(&table, &ran);
        let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
        let client = Client::new(endpoint.connect_lazy());
        // Up once a call goes through.
        rt::timeout(Duration::from_secs(30), async {
            while client
                .unary(
                    Request::new(message(u64::MAX, 0, 0)),
                    "/test.Check/One",
                    Codec::default(),
                )
                .await
                .is_err()
            {
                rt::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the server answers");
        ran.lock().unwrap().clear();

        let calls = 48;
        let silent = futures_util::future::join_all((0..4).map(|_| silent_call(&client)));
        let (done, _) = futures_util::join!(
            futures_util::stream::iter(0..calls)
                .map(|call| one_call(&client, call))
                .buffer_unordered(12)
                .collect::<Vec<_>>(),
            silent,
        );

        // Each call ran once, on the slot that answered it.
        let mut by_call: HashMap<u64, Vec<u32>> = HashMap::new();
        for &(call, slot) in ran.lock().unwrap().iter() {
            by_call.entry(call).or_default().push(slot);
        }
        assert_eq!(by_call.len(), calls as usize, "every call ran");
        let table = table.lock().unwrap();
        let mut moved = 0;
        for (call, key, slot, start, end) in done {
            assert_eq!(
                by_call[&call],
                [slot],
                "call {call} ran once, where it answered"
            );
            // On a slot that owned its key while the call was in flight.
            assert!(
                table.owned(key, slot, start, end),
                "call {call} for key {key} ran on slot {slot}, which didn't own it: {:?}",
                table.owners[&key]
            );
            moved += usize::from(table.owners[&key].len() > 1);
        }
        compio_sim::sometimes!(moved > 0, "calls run while their keys move");
    });
}

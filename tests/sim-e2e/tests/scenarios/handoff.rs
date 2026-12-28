//! Calls handed between slots, under faults: slots on one port, each
//! running the calls whose key it owns, whichever slot accepted them, while
//! calls, messages, streams and sockets fail at random and clients give up
//! on streams halfway. Every call ends by its deadline, and every answer
//! comes from the owner of its key. Then, with the faults cleared, a
//! graceful shutdown waits for the handed calls in flight: they answer in
//! full, and the slots end only after them.

use std::cell::RefCell;
use std::net::{IpAddr, SocketAddr};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use compio_sim::{buggify, machine, process, rand};
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::rt::sim::fault::{self, Site};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service, Slots, SlotsHandle};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Code, Request, Response, Status};

use crate::placements::{HashPlacement, shard_router};

const SLOTS: u32 = 3;
const PORT: u16 = 7400;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The slot that ran the call.
    #[prost(uint32, tag = "1")]
    ran_on: u32,
    #[prost(uint64, tag = "2")]
    value: u64,
}

type Codec = ProstCodec<Msg, Msg>;

/// `Ask` answers at once, `Count` streams `value` messages, `Nap` answers
/// after 300 ms; each names the slot it ran on.
struct Hand(u32);

impl NamedService for Hand {
    const NAME: &'static str = "test.Hand";
}

impl Service for Hand {
    async fn call(&self, call: Call) -> Status {
        let ran_on = self.0;
        let mut grpc = Grpc::new(Codec::default());
        if call.path() == "/test.Hand/Count" {
            return grpc
                .server_streaming(call, move |req: Request<Msg>| async move {
                    let n = req.into_inner().value;
                    let messages = (1..=n).map(move |value| Ok(Msg { ran_on, value }));
                    Ok(Response::new(Box::pin(futures_util::stream::iter(
                        messages,
                    ))))
                })
                .await;
        }
        let nap = call.path() == "/test.Hand/Nap";
        grpc.unary(call, move |req: Request<Msg>| async move {
            if nap {
                rt::sleep(Duration::from_millis(300)).await;
            }
            let value = req.into_inner().value;
            Ok(Response::new(Msg { ran_on, value }))
        })
        .await
    }
}

/// Counts the calls handed to the slot it observes.
struct Hops(Arc<AtomicU32>);

/// Follows nothing of a call.
struct Quiet;

impl CallSpan for Quiet {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

impl CallObserver for Hops {
    type Span = Quiet;

    fn on_start(&self, call: &CallInfo<'_>) -> Quiet {
        if call.is_handed_off() {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        Quiet
    }
}

/// Starts the slots on a machine of their own, counting the calls they
/// hand to each other in `hops`; their handle goes to `running` once they
/// serve.
fn start(running: &Rc<RefCell<Option<SlotsHandle>>>, hops: &Arc<AtomicU32>) -> IpAddr {
    let host = machine::add("slots", machine::add_datacenter());
    let (running, hops) = (running.clone(), hops.clone());
    process::Builder::new("slots")
        .machine(host)
        .cores(SLOTS as usize)
        .spawn(move || {
            let (running, hops) = (running.clone(), hops.clone());
            async move {
                let slots = Slots::new("hand", SLOTS as usize)
                    .add_server(move |slot| {
                        Server::builder()
                            .listen(SocketAddr::from(([0, 0, 0, 0], PORT)))
                            .route_by(HashPlacement::new(slot.count()), shard_router)
                            .observer(Hops(hops.clone()))
                            .add_service(Hand(slot.id().get()))
                    })
                    .serve();
                slots.ready().await.expect("the slots start");
                *running.borrow_mut() = Some(slots);
            }
        });
    host.ip()
}

/// Starts the slots and waits until they serve: their address, their
/// handle, and the count of the calls they handed to each other.
async fn started() -> (IpAddr, SlotsHandle, Arc<AtomicU32>) {
    let running = Rc::new(RefCell::new(None));
    let hops = Arc::new(AtomicU32::new(0));
    let ip = start(&running, &hops);
    loop {
        if let Some(slots) = running.borrow_mut().take() {
            return (ip, slots, hops);
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
}

/// A client on a connection of its own, so any slot may accept it.
fn client(ip: IpAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{}", SocketAddr::new(ip, PORT))).unwrap();
    Client::new(endpoint.connect_lazy())
}

/// A request for `key`, with `value` and a deadline of 2 s.
fn keyed(key: u64, value: u64) -> Request<Msg> {
    let mut req = Request::new(Msg { ran_on: 0, value });
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    req.set_timeout(Duration::from_secs(2));
    req
}

/// The slot that owns `key`.
fn owner(key: u64) -> u32 {
    HashPlacement::new(SLOTS).owner(key).get()
}

/// Calls `Ask` for `key`: on an answer, checks it came from the owner.
async fn ask(client: &Client<Channel>, key: u64) -> Result<(), Status> {
    let reply = client
        .unary(keyed(key, key), "/test.Hand/Ask", Codec::default())
        .await?
        .into_inner();
    assert_eq!((reply.ran_on, reply.value), (owner(key), key));
    Ok(())
}

/// Streams `Count` for `key`, reading `read` of its `n` messages (all of
/// them when `read` is `n`): each read one comes from the owner, in order.
async fn count(client: &Client<Channel>, key: u64, n: u64, read: u64) -> Result<(), Status> {
    let mut stream = client
        .server_streaming(keyed(key, n), "/test.Hand/Count", Codec::default())
        .await?
        .into_inner();
    for value in 1..=read {
        let Some(message) = stream.message().await? else {
            panic!("the stream ended after {} of {n} messages", value - 1);
        };
        assert_eq!((message.ran_on, message.value), (owner(key), value));
    }
    if read == n {
        assert!(stream.message().await?.is_none(), "more than {n} messages");
    }
    // Dropped halfway, the client cancels the rest.
    Ok(())
}

/// The codes a call may end with under the faults armed here.
fn expected(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unavailable
            | Code::Cancelled
            | Code::DeadlineExceeded
            | Code::Internal
            | Code::Unknown
            | Code::ResourceExhausted
    )
}

#[test]
fn handed_calls_under_faults_end_on_time_and_run_on_their_owner() {
    rt::test(|| async {
        let (ip, slots, hops) = started().await;
        buggify::allow_unreached();
        fault::chaos_on(
            [
                Site::ClientCall,
                Site::ClientMessage,
                Site::ServerCall,
                Site::ServerMessage,
                Site::ClientStream,
            ],
            0.05,
        )
        .unwrap();
        fault::chaos_on([Site::Read, Site::Write], 0.002).unwrap();
        let workers: Vec<_> = (0..4)
            .map(|_| {
                let client = client(ip);
                rt::spawn(async move {
                    let mut answered = 0;
                    for _ in 0..24 {
                        let key = rand::range(0..1_000u64);
                        let n = rand::range(1..4u64);
                        let call = async {
                            match rand::range(0..3) {
                                0 => ask(&client, key).await,
                                1 => count(&client, key, n, n).await,
                                _ => count(&client, key, n, rand::range(0..n)).await,
                            }
                        };
                        // Past the deadline, plus room for a reset or a
                        // delay fault: a call never hangs.
                        let ended = rt::timeout(Duration::from_secs(5), call)
                            .await
                            .expect("the call ends by its deadline");
                        match ended {
                            Ok(()) => answered += 1,
                            Err(status) => assert!(expected(&status), "{status:?}"),
                        }
                    }
                    answered
                })
            })
            .collect();
        let mut answered = 0;
        for worker in workers {
            answered += worker.await.unwrap();
        }
        assert!(answered > 0, "no call got through the faults");
        assert!(hops.load(Ordering::Relaxed) > 0, "no call was handed off");
        fault::clear();

        // Faults gone: calls are in flight as the graceful shutdown starts,
        // most of them handed to the slot that owns their key.
        let naps: Vec<_> = (0..9u64)
            .map(|key| {
                let client = client(ip);
                rt::spawn(async move {
                    let reply = client
                        .unary(keyed(key, key), "/test.Hand/Nap", Codec::default())
                        .await;
                    (key, reply.map(Response::into_inner), rt::now())
                })
            })
            .collect();
        rt::sleep(Duration::from_millis(100)).await;
        slots.shutdown();
        let stopped = rt::spawn(async move {
            slots.await.expect("the slots stop cleanly");
            rt::now()
        });
        let mut last: Option<Instant> = None;
        for nap in naps {
            let (key, reply, at) = nap.await.unwrap();
            let reply = reply.expect("a call in flight answers in full");
            assert_eq!((reply.ran_on, reply.value), (owner(key), key));
            last = last.max(Some(at));
        }
        let stopped = rt::timeout(Duration::from_secs(5), stopped)
            .await
            .expect("the slots end once their calls have")
            .unwrap();
        let last = last.expect("nine calls");
        assert!(stopped >= last, "the slots ended before a call they ran");
    });
}

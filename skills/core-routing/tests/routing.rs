//! The placement examples end to end: two cores route calls by a `tenant`
//! header, every call runs on its tenant's core whichever core accepted it,
//! and the response names that core. Runs on compio and on compio-sim;
//! the two cores share one thread here, which works
//! the same as one thread each.

use std::cell::{Cell, RefCell};
use std::future::poll_fn;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Poll, Waker};
use std::time::Duration;

use grpc_compio::client::{CoreAwareChannel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{Core, Placement, RouteKey};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Request, Response, Status, rt};
use skill_core_routing::{HashPlacement, Table, TablePlacement, by_header};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The core that answered.
    #[prost(uint32, tag = "1")]
    core: u32,
}

type Codec = ProstCodec<Msg, Msg>;

/// Answers with the core it runs on.
struct Where {
    core: u32,
}

impl NamedService for Where {
    const NAME: &'static str = "test.Where";
}

impl Service for Where {
    async fn call(&self, call: Call) -> Status {
        let core = self.core;
        Grpc::new(Codec::default())
            .unary(call, move |_req: Request<Msg>| async move {
                Ok(Response::new(Msg { core }))
            })
            .await
    }
}

/// Counts the calls a core ran for another core, as the skill shows.
#[derive(Clone, Default)]
struct Hops(Rc<Cell<u64>>);

struct Untracked;

impl CallSpan for Untracked {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

impl CallObserver for Hops {
    type Span = Untracked;

    fn on_start(&self, call: &CallInfo<'_>) -> Untracked {
        if call.is_handed_off() {
            self.0.set(self.0.get() + 1);
        }
        Untracked
    }
}

/// A one-shot stop signal for every core.
#[derive(Clone, Default)]
struct Stop(Rc<RefCell<(bool, Vec<Waker>)>>);

impl Stop {
    fn fire(&self) {
        let wakers = {
            let mut state = self.0.borrow_mut();
            state.0 = true;
            std::mem::take(&mut state.1)
        };
        for waker in wakers {
            waker.wake();
        }
    }

    async fn wait(self) {
        poll_fn(|cx| {
            let mut state = self.0.borrow_mut();
            if state.0 {
                return Poll::Ready(());
            }
            state.1.push(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }
}

/// The cores of a running test server.
struct Cores {
    addrs: Vec<std::net::SocketAddr>,
    stop: Stop,
    serving: Vec<rt::JoinHandle<Result<(), grpc_compio::transport::Error>>>,
}

impl Cores {
    async fn stop(self) {
        self.stop.fire();
        for serving in self.serving {
            serving.await.unwrap().unwrap();
        }
    }
}

/// Serves every core of a group, routing by `placement(core)`, each core
/// counting the calls handed to it in `hops`.
async fn serve<P: Placement>(cores: u32, placement: impl Fn(&Core) -> P, hops: &Hops) -> Cores {
    let stop = Stop::default();
    let mut addrs = Vec::new();
    let mut serving = Vec::new();
    for core in Core::group(cores) {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        addrs.push(listener.local_addr().unwrap());
        let mut server = Server::builder()
            .core(&core)
            .route_by(placement(&core), by_header("tenant"))
            .observer(hops.clone());
        let stopped = stop.clone().wait();
        let router = server.add_service(Where {
            core: core.id().get(),
        });
        serving.push(rt::spawn(async move {
            router.serve_with_listener(listener, stopped).await
        }));
    }
    Cores {
        addrs,
        stop,
        serving,
    }
}

fn tenant(name: &str) -> Request<Msg> {
    let mut req = Request::new(Msg::default());
    req.metadata_mut().insert("tenant", name.parse().unwrap());
    req
}

#[test]
fn a_table_places_tenants_and_calls_follow() {
    rt::test(|| async {
        let table = Table::new(2);
        let cores = serve(2, |_core| TablePlacement::new(&table), &Hops::default()).await;
        let tenants = ["a", "b", "c", "d"];
        for addr in &cores.addrs {
            let channel =
                CoreAwareChannel::new(Endpoint::from_shared(format!("http://{addr}")).unwrap())
                    .route_by(by_header("tenant"));
            let c = Client::new(channel.clone());
            for name in tenants {
                let reply = c
                    .unary(tenant(name), "/test.Where/Ask", Codec::default())
                    .await
                    .unwrap();
                let owner = table.place(RouteKey::from_bytes(name.as_bytes()));
                assert_eq!(reply.into_inner().core, owner.get());
                // The channel learned where the tenant lives.
                let key = RouteKey::from_bytes(name.as_bytes());
                assert_eq!(channel.cached_core(key), Some(owner));
            }
            channel.shutdown();
        }
        // Four tenants, two each.
        for core in 0..2 {
            assert_eq!(table.load(grpc_compio::routing::CoreId::new(core)), 2);
        }
        cores.stop().await;
    });
}

#[test]
fn a_hash_places_keys_without_a_table() {
    rt::test(|| async {
        let placement = HashPlacement::new(2);
        let cores = serve(2, |core| HashPlacement::new(core.count()), &Hops::default()).await;
        let c = Client::new(
            Endpoint::from_shared(format!("http://{}", cores.addrs[1]))
                .unwrap()
                .connect_lazy(),
        );
        for shard in 0..8u64 {
            let reply = c
                .unary(
                    tenant(&shard.to_string()),
                    "/test.Where/Ask",
                    Codec::default(),
                )
                .await
                .unwrap();
            let owner = placement.owner(RouteKey::from(shard));
            let hint = reply.metadata().get("compio-owner-core").unwrap();
            assert_eq!(hint.to_str().unwrap(), owner.to_string());
            assert_eq!(reply.into_inner().core, owner.get());
        }
        c.inner().close();
        cores.stop().await;
    });
}

/// `Arc<Table>` crosses threads: one table for every core's thread.
#[test]
fn the_table_is_shared_across_threads() {
    let table = Table::new(3);
    let threads: Vec<_> = (0..3)
        .map(|_| {
            let table: Arc<Table> = table.clone();
            std::thread::spawn(move || table.place(RouteKey::from(9)))
        })
        .collect();
    let owners: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert!(owners.iter().all(|owner| *owner == owners[0]));
}

/// A call for core 1's key, sent to core 0, hops once and names its owner;
/// the channel then steers the key's calls to core 1, and they stop hopping
/// (on compio; compio-sim moves no socket between cores yet).
#[test]
fn steered_calls_stop_hopping() {
    rt::test(|| async {
        let placement = HashPlacement::new(2);
        let hops = Hops::default();
        let cores = serve(2, |core| HashPlacement::new(core.count()), &hops).await;
        let shard = (0..u64::MAX)
            .find(|shard| placement.owner(RouteKey::from(*shard)).get() == 1)
            .unwrap();
        let channel = CoreAwareChannel::new(
            Endpoint::from_shared(format!("http://{}", cores.addrs[0])).unwrap(),
        )
        .route_by(by_header("tenant"));
        let c = Client::new(channel.clone());
        let ask = || {
            c.unary(
                tenant(&shard.to_string()),
                "/test.Where/Ask",
                Codec::default(),
            )
        };

        let first = ask().await.unwrap();
        let hint = first.metadata().get("compio-owner-core").unwrap();
        assert_eq!(hint.to_str().unwrap(), "1");
        assert_eq!(first.into_inner().core, 1);
        assert_eq!(hops.0.get(), 1, "the first call hopped");

        if cfg!(compio_sim) {
            // compio-sim moves no socket between cores yet: a steered
            // connection is served where it lands, and calls keep working
            // by the hop.
            for _ in 0..5 {
                assert_eq!(ask().await.unwrap().into_inner().core, 1);
            }
            channel.shutdown();
            cores.stop().await;
            return;
        }
        // The steered connection opens in the background; until it is up,
        // calls take the ordinary connection and hop.
        rt::timeout(Duration::from_secs(10), async {
            while ask()
                .await
                .unwrap()
                .metadata()
                .get("compio-owner-core")
                .is_some()
            {
                rt::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("calls move to a connection steered to core 1");
        let hopped = hops.0.get();
        for _ in 0..5 {
            let reply = ask().await.unwrap();
            assert!(reply.metadata().get("compio-owner-core").is_none());
            assert_eq!(reply.into_inner().core, 1);
        }
        assert_eq!(hops.0.get(), hopped, "steered calls don't hop");
        channel.shutdown();
        cores.stop().await;
    });
}

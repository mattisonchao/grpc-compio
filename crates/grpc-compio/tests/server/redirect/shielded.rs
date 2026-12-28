//! A shielded service's call handed to another slot: its handler runs on
//! after its client reset the call or its deadline passed, and the call
//! keeps its place on the connection that accepted it until the handler
//! ends.

use super::*;

/// Counts the calls it starts and ends. A call for `0` waits, once its
/// caller is gone, for `go`.
#[derive(Clone, Default)]
struct Lingers {
    started: Arc<AtomicU32>,
    ended: Arc<AtomicU32>,
    go: Arc<AtomicBool>,
}

impl NamedService for Lingers {
    const NAME: &'static str = "test.Lingers";
}

impl Service for Lingers {
    async fn call(&self, call: Call) -> Status {
        let this = self.clone();
        this.started.fetch_add(1, Ordering::SeqCst);
        Grpc::new(Codec::default())
            .unary(call, move |req: Request<Msg>| async move {
                if req.get_ref().value == 0 {
                    let caller = req.caller_gone().expect("a shielded call has its token");
                    caller.gone().await;
                    while !this.go.load(Ordering::SeqCst) {
                        rt::sleep(Duration::from_millis(5)).await;
                    }
                }
                this.ended.fetch_add(1, Ordering::SeqCst);
                Ok(Response::new(msg(1)))
            })
            .await
    }

    fn is_shielded(&self) -> bool {
        true
    }
}

/// How the call ends for its client while its handler runs on.
#[derive(Clone, Copy, Debug)]
enum Goes {
    /// The client resets it: no last frame goes out.
    Reset,
    /// The server's deadline passes: `DEADLINE_EXCEEDED` is its last frame.
    Deadline,
}

/// A shielded call handed from slot 0 to slot 1 runs on there after it
/// ended for its client (`goes`), and the connection that accepted it,
/// which takes one call at a time, holds the next call until that handler
/// ends: the call counts there until then, as one run where it arrived
/// does.
async fn holds_its_place(goes: Goes) {
    let lingers = Lingers::default();
    let service = lingers.clone();
    let custom: Custom = Arc::new(move |slot, server| {
        let server = match goes {
            Goes::Reset => server,
            Goes::Deadline => server.timeout(Duration::from_secs(1)),
        };
        server
            .concurrency_limit_per_connection(1)
            .route_by(HashPlacement::new(slot.count()), shard_router)
            .add_service(service.clone())
    });
    let cluster = Cluster::start(2, Routing::Custom(custom), plain).await;
    let key = HashPlacement::new(2).key_on(1);
    let c = cluster.client(0);
    let path = "/test.Lingers/Wait";
    let call = |value| {
        let c = c.clone();
        rt::spawn(async move {
            c.unary(keyed(msg(value), key), path, Codec::default())
                .await
        })
    };
    let first = call(0);
    match goes {
        Goes::Reset => {
            let started = async {
                while lingers.started.load(Ordering::SeqCst) == 0 {
                    rt::sleep(Duration::from_millis(2)).await;
                }
            };
            rt::timeout(Duration::from_secs(10), started)
                .await
                .expect("the call starts on slot 1");
            drop(first);
        }
        Goes::Deadline => {
            let ended = rt::timeout(Duration::from_secs(10), first)
                .await
                .expect("the call ends for its client")
                .unwrap();
            assert_eq!(ended.unwrap_err().code(), Code::DeadlineExceeded);
        }
    }
    // Its handler runs on, shielded.
    let next = call(1);
    rt::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        lingers.started.load(Ordering::SeqCst),
        1,
        "the next call ran while the shielded handler still held its place ({goes:?})"
    );
    assert_eq!(lingers.ended.load(Ordering::SeqCst), 0);
    lingers.go.store(true, Ordering::SeqCst);
    let reply = rt::timeout(Duration::from_secs(10), next)
        .await
        .expect("the next call runs once the handler ended")
        .unwrap()
        .unwrap();
    assert_eq!(reply.into_inner().value, 1);
    assert_eq!(lingers.ended.load(Ordering::SeqCst), 2);
    cluster.stop().await;
}

#[test]
fn a_handed_shielded_call_holds_its_place_until_its_handler_ends() {
    rt::test(|| async {
        holds_its_place(Goes::Reset).await;
        holds_its_place(Goes::Deadline).await;
    });
}

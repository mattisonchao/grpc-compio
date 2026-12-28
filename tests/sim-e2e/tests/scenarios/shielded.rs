//! Shielded services (`Service::is_shielded`): a change made in two steps,
//! with a wait between them, is never left half done by a caller that goes
//! away. Clients give up on short deadlines, and a client's process dies
//! mid-call, breaking its connection; every change that started still
//! finishes, and a graceful shutdown waits for the one still running after
//! its caller died.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt::sim::{Cluster, NodeCx};
use grpc_compio::rt::{self};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Code, Request, Response, Status};

const PATH: &str = "/test.Ledger/Move";

/// How long the change of the client whose process dies takes: longer than
/// the rest of the scenario before the shutdown.
const DOOMED_MS: u64 = 10_000;

#[derive(Clone, PartialEq, prost::Message)]
struct Move {
    /// How long the change waits between its two steps.
    #[prost(uint64, tag = "1")]
    work_ms: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Moved {}

/// What the ledger's handlers did.
#[derive(Default)]
struct Book {
    /// Changes whose first step was made.
    started: Cell<u32>,
    /// The doomed client's change started.
    doomed: Cell<bool>,
    /// Changes whose second step was made too.
    finished: Cell<u32>,
    /// Changes that finished after their caller had gone, with the token
    /// fired.
    alone: Cell<u32>,
}

/// A shielded service whose one method changes the book in two steps.
struct Ledger(Rc<Book>);

impl NamedService for Ledger {
    const NAME: &'static str = "test.Ledger";
}

impl Service for Ledger {
    async fn call(&self, call: Call) -> Status {
        let book = &self.0;
        Grpc::new(ProstCodec::<Moved, Move>::default())
            .unary(call, |request: Request<Move>| async move {
                let caller = request.caller_gone().expect("a shielded call");
                book.started.set(book.started.get() + 1);
                if request.get_ref().work_ms == DOOMED_MS {
                    book.doomed.set(true);
                }
                rt::sleep(Duration::from_millis(request.get_ref().work_ms)).await;
                book.finished.set(book.finished.get() + 1);
                if caller.is_gone() {
                    book.alone.set(book.alone.get() + 1);
                }
                Ok(Response::new(Moved {}))
            })
            .await
    }

    fn is_shielded(&self) -> bool {
        true
    }
}

/// One call to the ledger, with a change that waits `work_ms` and a
/// deadline of `timeout`.
async fn move_once(
    client: &Client<grpc_compio::client::Channel>,
    work_ms: u64,
    timeout: Duration,
) -> Result<(), Status> {
    let mut request = Request::new(Move { work_ms });
    request.set_timeout(timeout);
    let codec = ProstCodec::<Move, Moved>::default();
    client.unary(request, PATH, codec).await.map(drop)
}

#[test]
fn shielded_changes_finish_after_their_callers_go() {
    rt::test(|| async {
        let book = Rc::new(Book::default());
        let cluster = Cluster::builder()
            .nodes(1)
            .start({
                let book = book.clone();
                move |_: NodeCx| {
                    let book = book.clone();
                    async move {
                        Server::builder()
                            .shutdown_grace(Duration::from_secs(30))
                            .add_service(Ledger(book))
                    }
                }
            })
            .await
            .unwrap();

        // An impatient client: changes of 5 to 60 ms, deadlines of 1 to
        // 40 ms. Most of its calls fail DEADLINE_EXCEEDED, their changes
        // running on.
        let impatient = cluster.spawn_client("impatient", {
            let uri = cluster[0].uri();
            async move {
                let client = Client::new(Endpoint::try_from(uri).unwrap().connect_lazy());
                let mut expired = 0u32;
                for _ in 0..30 {
                    let work = 5 + rt::random_u64() % 56;
                    let timeout = Duration::from_millis(1 + rt::random_u64() % 40);
                    match move_once(&client, work, timeout).await {
                        Ok(()) => {}
                        Err(status) => {
                            assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
                            expired += 1;
                        }
                    }
                }
                expired
            }
        });
        // A client whose process dies while its long change runs.
        let doomed = cluster.spawn_client("doomed", {
            let uri = cluster[0].uri();
            async move {
                let client = Client::new(Endpoint::try_from(uri).unwrap().connect_lazy());
                let _ = move_once(&client, DOOMED_MS, Duration::from_secs(60)).await;
            }
        });
        let expired = impatient.join().await;
        // Its change is under way by now; then its connection breaks.
        while !book.doomed.get() {
            rt::sleep(Duration::from_millis(10)).await;
        }
        compio_sim::process::kill(doomed.process());

        // The shutdown waits for the change whose caller died.
        let stopped = rt::now();
        cluster[0]
            .shutdown(Duration::from_secs(30))
            .await
            .expect("the server drains");
        assert!(
            rt::now() - stopped > Duration::from_millis(100),
            "it waited"
        );
        // Calls that expired on their way never started a change.
        assert!(book.started.get() <= 31, "{}", book.started.get());
        assert_eq!(
            book.finished.get(),
            book.started.get(),
            "a change left half done"
        );
        // The doomed change ran on alone, and so did those of expired calls
        // (not all of them: a reply can be on its way as a deadline passes).
        assert!(book.alone.get() >= 1, "the doomed change ran on alone");
        assert!(
            book.alone.get() <= expired + 1,
            "{} > {expired} + 1",
            book.alone.get()
        );
    });
}

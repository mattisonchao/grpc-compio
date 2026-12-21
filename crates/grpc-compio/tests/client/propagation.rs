//! `Request::propagate_from`: a client call a handler makes from its own
//! request ends by the parent call's deadline, and is cancelled when the parent
//! call is (reset by its client, or past its deadline), as gRPC C++
//! `ClientContext::FromServerContext`. A parent that ends normally cancels
//! nothing.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, Server};
use grpc_compio::{Code, PropagationOptions, Request, Response, Status, rt};

use crate::common::script::{End, Seen, forever, path, script};
use crate::common::{Running, start};
use crate::timeout::timeout_of;

type Codec = ProstCodec<(), ()>;

/// How the `Front` handler makes its child call to `Back`.
#[derive(Clone, Copy)]
struct Plan {
    options: PropagationOptions,
    /// The child's own timeout.
    child_timeout: Option<Duration>,
    /// How long after the parent starts the child does.
    start_after: Duration,
    /// The parent answers at once, instead of holding.
    parent_returns: bool,
    /// When `Back` answers; `None` holds.
    back_answers_after: Option<Duration>,
}

impl Default for Plan {
    fn default() -> Self {
        Plan {
            options: PropagationOptions::default(),
            child_timeout: None,
            start_after: Duration::ZERO,
            parent_returns: false,
            back_answers_after: None,
        }
    }
}

type Slot = Rc<RefCell<Option<Result<(), Status>>>>;

struct Setup {
    server: Running,
    client: Client<Channel>,
    /// What `Back` saw: the child call.
    back: Seen,
    /// How the child call ended.
    child: Slot,
    /// `Front`'s handler has started: the server has the parent call.
    front: Rc<Cell<bool>>,
}

/// A server whose `Front` handler spawns a child call to its own `Back`,
/// propagated from the `Front` request as `plan` says.
async fn setup(plan: Plan) -> Setup {
    let back = Seen::default();
    let child: Slot = Rc::default();
    let channel: Rc<RefCell<Option<Channel>>> = Rc::default();
    let front: Rc<Cell<bool>> = Rc::default();
    let service = script({
        let (back, child, channel, front) =
            (back.clone(), child.clone(), channel.clone(), front.clone());
        move |call: Call| {
            let (back, child, channel, front) =
                (back.clone(), child.clone(), channel.clone(), front.clone());
            async move {
                let mut grpc = Grpc::new(Codec::default());
                if call.path() == path("Back") {
                    let guard = back.start(&call);
                    let answered = grpc
                        .unary(call, |_| async move {
                            match plan.back_answers_after {
                                Some(after) => rt::sleep(after).await,
                                None => forever().await,
                            }
                            Ok(Response::new(()))
                        })
                        .await;
                    return guard.finish(answered);
                }
                grpc.unary(call, |parent: Request<()>| async move {
                    front.set(true);
                    let mut request = Request::new(());
                    if let Some(timeout) = plan.child_timeout {
                        request.set_timeout(timeout);
                    }
                    request.propagate_from_with(&parent, plan.options);
                    let client = Client::new(channel.borrow().clone().unwrap());
                    rt::spawn(async move {
                        rt::sleep(plan.start_after).await;
                        let ended = client
                            .unary(request, &path("Back"), Codec::default())
                            .await
                            .map(drop);
                        *child.borrow_mut() = Some(ended);
                    })
                    .detach();
                    if !plan.parent_returns {
                        forever().await;
                    }
                    Ok(Response::new(()))
                })
                .await
            }
        }
    });
    let server = start(service, Server::builder()).await;
    let connected = Endpoint::from_shared(format!("http://{}", server.addr))
        .unwrap()
        .connect_lazy();
    *channel.borrow_mut() = Some(connected.clone());
    Setup {
        server,
        client: Client::new(connected),
        back,
        child,
        front,
    }
}

/// Waits up to ten seconds for `ready` to give a value: steps of a loaded
/// machine take their time, and only a hang should fail (#174).
async fn until<T>(what: &str, ready: impl Fn() -> Option<T>) -> T {
    for _ in 0..2000 {
        if let Some(value) = ready() {
            return value;
        }
        rt::sleep(Duration::from_millis(5)).await;
    }
    panic!("still waiting for {what}");
}

async fn child_ended(setup: &Setup) -> Result<(), Status> {
    until("the child call to end", || setup.child.borrow_mut().take()).await
}

async fn back_started(setup: &Setup) {
    until("the child call to reach Back", || {
        (setup.back.calls.get() > 0).then_some(())
    })
    .await;
}

/// Calls `Front` on a spawned task, with `timeout` if given; the handle
/// cancels it.
fn call_front(
    setup: &Setup,
    timeout: Option<Duration>,
) -> (
    grpc_compio::CancellationHandle,
    rt::JoinHandle<Result<(), Status>>,
) {
    let mut request = Request::new(());
    if let Some(timeout) = timeout {
        request.set_timeout(timeout);
    }
    let cancel = request.cancellation_handle();
    let client = setup.client.clone();
    let parent = rt::spawn(async move {
        client
            .unary(request, &path("Front"), Codec::default())
            .await
            .map(drop)
    });
    (cancel, parent)
}

fn code(result: Result<(), Status>) -> Code {
    match result {
        Ok(()) => Code::Ok,
        Err(status) => status.code(),
    }
}

/// The `grpc-timeout` the child call sent to `Back`.
fn back_timeout(setup: &Setup) -> Duration {
    let headers = setup.back.headers.borrow();
    timeout_of(headers.get("grpc-timeout").unwrap().to_str().unwrap())
}

#[test]
fn the_child_ends_by_the_parents_deadline() {
    rt::test(|| async {
        let setup = setup(Plan {
            child_timeout: Some(Duration::from_secs(60)),
            ..Plan::default()
        })
        .await;
        let (_cancel, _parent) = call_front(&setup, Some(Duration::from_secs(2)));
        back_started(&setup).await;
        let left = back_timeout(&setup);
        assert!(left <= Duration::from_secs(2), "{left:?}");
        assert!(left > Duration::from_secs(1), "{left:?}");
        // Then the parent's deadline ends the child too: by the same
        // deadline, or by the parent's cancellation, whichever comes first.
        let ended = code(child_ended(&setup).await);
        assert!(
            matches!(ended, Code::DeadlineExceeded | Code::Cancelled),
            "{ended:?}"
        );
        setup.server.shutdown().await;
    });
}

#[test]
fn without_deadline_propagation_the_child_keeps_its_own() {
    rt::test(|| async {
        let setup = setup(Plan {
            options: PropagationOptions::new().deadline(false),
            child_timeout: Some(Duration::from_secs(60)),
            ..Plan::default()
        })
        .await;
        let (cancel, _parent) = call_front(&setup, Some(Duration::from_secs(2)));
        back_started(&setup).await;
        let left = back_timeout(&setup);
        assert!(left > Duration::from_secs(50), "{left:?}");
        cancel.cancel();
        setup.server.shutdown().await;
    });
}

#[test]
fn cancelling_the_parent_cancels_the_child() {
    rt::test(|| async {
        let setup = setup(Plan::default()).await;
        let (cancel, parent) = call_front(&setup, None);
        back_started(&setup).await;
        cancel.cancel();
        assert_eq!(code(parent.await.unwrap()), Code::Cancelled);
        assert_eq!(code(child_ended(&setup).await), Code::Cancelled);
        assert_eq!(setup.back.ended().await, End::Cancelled);
        setup.server.shutdown().await;
    });
}

#[test]
fn without_cancellation_propagation_the_child_runs_on() {
    rt::test(|| async {
        let setup = setup(Plan {
            options: PropagationOptions::new().cancellation(false),
            back_answers_after: Some(Duration::from_millis(500)),
            ..Plan::default()
        })
        .await;
        let (cancel, parent) = call_front(&setup, None);
        back_started(&setup).await;
        cancel.cancel();
        assert_eq!(code(parent.await.unwrap()), Code::Cancelled);
        assert_eq!(code(child_ended(&setup).await), Code::Ok);
        assert_eq!(setup.back.ended().await, End::Finished);
        setup.server.shutdown().await;
    });
}

#[test]
fn the_parents_deadline_passing_cancels_the_child() {
    rt::test(|| async {
        // Only cancellation propagates: the child has no deadline of its
        // own, so only the parent's cancellation ends it.
        let setup = setup(Plan {
            options: PropagationOptions::new().deadline(false),
            ..Plan::default()
        })
        .await;
        let (_cancel, parent) = call_front(&setup, Some(Duration::from_millis(300)));
        back_started(&setup).await;
        assert_eq!(code(parent.await.unwrap()), Code::DeadlineExceeded);
        assert_eq!(code(child_ended(&setup).await), Code::Cancelled);
        assert_eq!(setup.back.ended().await, End::Cancelled);
        setup.server.shutdown().await;
    });
}

#[test]
fn a_child_of_a_cancelled_parent_never_starts() {
    rt::test(|| async {
        // Cancelled once the server has the parent call (a fixed pause
        // could cancel it first, and then there is no child at all), well
        // before the child would start (#174).
        let setup = setup(Plan {
            start_after: Duration::from_millis(2500),
            ..Plan::default()
        })
        .await;
        let (cancel, parent) = call_front(&setup, None);
        until("the parent call to reach Front", || {
            setup.front.get().then_some(())
        })
        .await;
        cancel.cancel();
        assert_eq!(code(parent.await.unwrap()), Code::Cancelled);
        assert_eq!(code(child_ended(&setup).await), Code::Cancelled);
        assert_eq!(setup.back.calls.get(), 0);
        setup.server.shutdown().await;
    });
}

#[test]
fn a_child_after_the_parents_deadline_is_never_sent() {
    rt::test(|| async {
        // The parent's deadline must not pass before the server has the
        // call, or there is no child at all: the channel connects first,
        // and the deadline leaves a loaded machine time to deliver it; the
        // child starts after it (#174).
        let setup = setup(Plan {
            options: PropagationOptions::new().cancellation(false),
            start_after: Duration::from_millis(2500),
            ..Plan::default()
        })
        .await;
        setup.client.inner().ready().await.unwrap();
        let (_cancel, parent) = call_front(&setup, Some(Duration::from_secs(2)));
        assert_eq!(code(parent.await.unwrap()), Code::DeadlineExceeded);
        assert_eq!(code(child_ended(&setup).await), Code::DeadlineExceeded);
        assert_eq!(setup.back.calls.get(), 0);
        setup.server.shutdown().await;
    });
}

#[test]
fn a_parent_that_ends_normally_cancels_nothing() {
    rt::test(|| async {
        let setup = setup(Plan {
            parent_returns: true,
            back_answers_after: Some(Duration::from_millis(300)),
            ..Plan::default()
        })
        .await;
        let (_cancel, parent) = call_front(&setup, None);
        assert_eq!(code(parent.await.unwrap()), Code::Ok);
        assert_eq!(code(child_ended(&setup).await), Code::Ok);
        assert_eq!(setup.back.ended().await, End::Finished);
        setup.server.shutdown().await;
    });
}

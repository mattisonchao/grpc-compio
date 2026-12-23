//! `Server::authenticate`: a check of who sends each call, which may wait,
//! before the call is routed or any of its body is read.

use std::future::pending;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::metadata::MetadataValue;
use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest};
use grpc_compio::server::{
    Authenticate, Call, HandlerPanics, IncomingCall, RequestHead, Router, Server, ServerBridge,
    Service, SlotsHandle,
};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan, InterceptorLayer};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Request, Status, rt};

use crate::common::placements::{HashPlacement, shard_router};
use crate::common::{
    Answer, call, connect, framed, on_own_ports, on_slots, read_answer, request, stop_slots,
};
#[cfg(feature = "http1")]
use crate::http1_serving;

const SOON: Duration = Duration::from_secs(5);

/// Who sent a call, as the check found.
#[derive(Clone, Debug, PartialEq)]
struct User(String);

/// What the check, the router, the placement and the handler did.
#[derive(Default)]
struct Seen {
    checked: AtomicUsize,
    /// Checks dropped while they waited.
    dropped: AtomicUsize,
    routed: AtomicUsize,
    placed: AtomicUsize,
    handled: AtomicUsize,
    /// The status of each call the observer saw end.
    ended: Mutex<Vec<Code>>,
    /// Lets the checks that wait go on.
    go: AtomicBool,
}

impl Seen {
    fn counts(&self) -> [usize; 4] {
        let counts = [&self.checked, &self.routed, &self.placed, &self.handled];
        counts.map(|count| count.load(Ordering::SeqCst))
    }
}

async fn reaches(count: &AtomicUsize, wanted: usize) {
    let there = async {
        while count.load(Ordering::SeqCst) < wanted {
            rt::sleep(Duration::from_millis(1)).await;
        }
    };
    rt::timeout(SOON, there).await.expect("it gets there");
}

/// Knows a caller by its `x-user` header. With `x-wait`, it waits first:
/// until told to go on, or (`forever`) for ever.
#[derive(Clone)]
struct ByHeader(Arc<Seen>);

/// Counts a check dropped while it waited.
struct Waits<'a>(&'a Seen, bool);

impl Drop for Waits<'_> {
    fn drop(&mut self) {
        if !self.1 {
            self.0.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl Authenticate for ByHeader {
    async fn authenticate(&self, request: &mut RequestHead<'_>) -> Result<(), Status> {
        self.0.checked.fetch_add(1, Ordering::SeqCst);
        let mut waits = Waits(&self.0, false);
        match request.headers().get("x-wait") {
            Some(how) if how == "forever" => pending().await,
            Some(how) if how == "panic" => panic!("as the test asks"),
            Some(_) => {
                while !self.0.go.load(Ordering::SeqCst) {
                    rt::sleep(Duration::from_millis(1)).await;
                }
            }
            None => {}
        }
        waits.1 = true;
        let Some(user) = request.headers().get("x-user") else {
            return Err(Status::unauthenticated("who are you?"));
        };
        let user = User(user.to_str().unwrap().to_owned());
        request.extensions_mut().insert(user);
        Ok(())
    }
}

/// Answers with its label and who called, as the check said.
struct WhoAmI(String, Arc<Seen>);

impl Service for WhoAmI {
    async fn call(&self, mut call: Call) -> Status {
        self.1.handled.fetch_add(1, Ordering::SeqCst);
        let user = call.extensions_mut().get::<User>();
        let user = user.map_or("nobody".to_owned(), |user| user.0.clone());
        let note = call
            .headers()
            .get("x-note")
            .map(|note| note.to_str().unwrap());
        Status::ok(format!("{} {user}{}", self.0, note.unwrap_or_default()))
    }
}

struct Ends(Arc<Seen>);

impl CallObserver for Ends {
    type Span = Ends;
    fn on_start(&self, _call: &CallInfo<'_>) -> Ends {
        Ends(self.0.clone())
    }
}

impl CallSpan for Ends {
    fn on_end(self, status: &Status, _elapsed: Duration) {
        self.0.ended.lock().unwrap().push(status.code());
    }
}

/// A hash placement that counts what it is asked.
#[derive(Clone)]
struct Counting(HashPlacement, Arc<Seen>);

impl Placement for Counting {
    fn lookup(&self, key: RouteKey) -> Lookup {
        self.1.placed.fetch_add(1, Ordering::SeqCst);
        self.0.lookup(key)
    }
}

/// `server` with the check, routing by key, answering as `label`.
fn checked(server: Server, slots: u32, label: String, seen: &Arc<Seen>) -> Router {
    let routed = seen.clone();
    server
        .observer(Ends(seen.clone()))
        .authenticate(ByHeader(seen.clone()))
        .route_by(
            Counting(HashPlacement::new(slots), seen.clone()),
            move |req: &RouteRequest| {
                routed.routed.fetch_add(1, Ordering::SeqCst);
                shard_router(req)
            },
        )
        .fallback(WhoAmI(label, seen.clone()))
}

/// Two slots, each on its own port, with `configure`'s settings.
async fn start(
    configure: impl Fn(Server) -> Server + Send + Sync + 'static,
) -> (SlotsHandle, Vec<SocketAddr>, Arc<Seen>) {
    let seen = Arc::<Seen>::default();
    let of_slots = seen.clone();
    let (slots, addrs) = on_own_ports(2, move |slot| {
        let server = configure(Server::builder());
        checked(server, 2, format!("slot {}", slot.id()), &of_slots)
    })
    .await;
    (slots, addrs, seen)
}

/// A call as `headers` say, with a key slot 1 owns.
async fn ask(h2: &mut h2::client::SendRequest<Bytes>, headers: &[(&str, &str)]) -> Answer {
    let key = HashPlacement::new(2).key_on(1).to_string();
    let headers = [headers, &[("shard-id", key.as_str())]].concat();
    let asked = call(h2, request("/test.Any/Call", &headers), framed(b"hi"));
    rt::timeout(SOON, asked).await.expect("an answer")
}

/// The handler on another slot sees who the check on the accepting slot
/// found.
#[test]
fn the_identity_reaches_the_handler_on_another_slot() {
    rt::test(|| async {
        let (slots, addrs, seen) = start(|server| server).await;
        let mut h2 = connect(addrs[0]).await;
        let answer = ask(&mut h2, &[("x-user", "ann")]).await;
        assert_eq!(answer.status().message(), "slot 1 ann");
        // Checked once, though two slots looked its owner up.
        assert_eq!(seen.counts(), [1, 1, 2, 1]);
        drop(h2);
        stop_slots(slots).await;
    });
}

/// A refused call reaches neither the router nor the placement, whether the
/// check waited or not, and none of its body is read: the client has no more
/// room than the stream's window.
#[test]
fn a_refused_call_goes_nowhere_and_its_body_stays_unread() {
    const WINDOW: usize = 64 * 1024;
    rt::test(|| async {
        let (slots, addrs, seen) = start(|server| {
            server
                .initial_stream_window_size(WINDOW as u32)
                .initial_connection_window_size(4 * WINDOW as u32)
        })
        .await;
        let mut h2 = connect(addrs[0]).await;
        let refused = ask(&mut h2, &[]).await;
        assert_eq!(refused.code(), Code::Unauthenticated);
        assert_eq!(refused.status().message(), "who are you?");
        assert!(refused.trailers.is_none(), "one header block");
        assert_eq!(seen.counts(), [1, 0, 0, 0]);

        // One that waits, with a body larger than the window.
        let mut send = h2.clone().ready().await.unwrap();
        let slow = request("/test.Any/Call", &[("x-wait", "yes")]);
        let (response, mut body) = send.send_request(slow, false).unwrap();
        let mut sent = 0;
        body.reserve_capacity(16 * WINDOW);
        loop {
            let room = std::future::poll_fn(|cx| body.poll_capacity(cx));
            match rt::timeout(Duration::from_millis(200), room).await {
                Ok(room) => {
                    let room = room.unwrap().unwrap();
                    body.send_data(Bytes::from(vec![0; room]), false).unwrap();
                    sent += room;
                    body.reserve_capacity(16 * WINDOW);
                }
                Err(_) => break,
            }
        }
        assert_eq!(sent, WINDOW, "none of it was given back");
        seen.go.store(true, Ordering::SeqCst);
        let refused = rt::timeout(SOON, read_answer(response)).await.unwrap();
        assert_eq!(refused.code(), Code::Unauthenticated);
        assert_eq!(seen.counts(), [2, 0, 0, 0]);
        // The observer sees refused calls end, as every call answered.
        assert_eq!(*seen.ended.lock().unwrap(), [Code::Unauthenticated; 2]);
        drop((h2, send, body));
        stop_slots(slots).await;
    });
}

/// Many calls wait at once, and hold up no other on their connection.
#[test]
fn slow_checks_hold_up_no_other_call() {
    rt::test(|| async {
        let (slots, addrs, seen) = start(|server| server).await;
        let h2 = connect(addrs[0]).await;
        let slow: Vec<_> = (0..50)
            .map(|_| {
                let mut h2 = h2.clone();
                rt::spawn(
                    async move { ask(&mut h2, &[("x-user", "slow"), ("x-wait", "yes")]).await },
                )
            })
            .collect();
        reaches(&seen.checked, 50).await;
        for _ in 0..10 {
            let answer = ask(&mut h2.clone(), &[("x-user", "ann")]).await;
            assert_eq!(answer.status().message(), "slot 1 ann");
        }
        assert_eq!(seen.handled.load(Ordering::SeqCst), 10);
        seen.go.store(true, Ordering::SeqCst);
        for answer in slow {
            assert_eq!(answer.await.unwrap().status().message(), "slot 1 slow");
        }
        assert_eq!(seen.dropped.load(Ordering::SeqCst), 0);
        drop(h2);
        stop_slots(slots).await;
    });
}

/// The deadline, a reset and the end of a shutdown's grace each end the
/// wait: the check is dropped, and the call goes nowhere.
#[test]
fn a_check_waits_no_longer_than_its_call() {
    const FOREVER: (&str, &str) = ("x-wait", "forever");
    rt::test(|| async {
        let grace = Duration::from_millis(100);
        let (slots, addrs, seen) = start(move |server| server.shutdown_grace(grace)).await;
        let mut h2 = connect(addrs[0]).await;
        let expired = ask(&mut h2, &[FOREVER, ("grpc-timeout", "50m")]).await;
        assert_eq!(expired.code(), Code::DeadlineExceeded);
        reaches(&seen.dropped, 1).await;

        let mut send = h2.clone().ready().await.unwrap();
        let slow = request("/test.Any/Call", &[FOREVER]);
        let (response, mut body) = send.send_request(slow, false).unwrap();
        reaches(&seen.checked, 2).await;
        body.send_reset(h2::Reason::CANCEL);
        drop(response);
        reaches(&seen.dropped, 2).await;

        let waits = {
            let mut h2 = h2.clone();
            rt::spawn(async move { ask(&mut h2, &[FOREVER]).await })
        };
        reaches(&seen.checked, 3).await;
        stop_slots(slots).await;
        assert_eq!(seen.dropped.load(Ordering::SeqCst), 3);
        assert_eq!(waits.await.unwrap().code(), Code::Cancelled);
        assert_eq!(seen.counts(), [3, 0, 0, 0]);
        let ended = [Code::DeadlineExceeded, Code::Cancelled, Code::Cancelled];
        assert_eq!(*seen.ended.lock().unwrap(), ended);
    });
}

/// The call filter runs first: what it refuses isn't checked.
#[test]
fn the_call_filter_comes_first() {
    rt::test(|| async {
        let (slots, addrs, seen) = start(|server| {
            server.call_filter(|call: &IncomingCall<'_>| {
                match call.headers().contains_key("x-user") {
                    true => Ok(()),
                    false => Err(Status::resource_exhausted("no quota")),
                }
            })
        })
        .await;
        let mut h2 = connect(addrs[0]).await;
        assert_eq!(ask(&mut h2, &[]).await.code(), Code::ResourceExhausted);
        assert_eq!(seen.counts(), [0; 4]);
        assert_eq!(ask(&mut h2, &[("x-user", "ann")]).await.code(), Code::Ok);
        drop(h2);
        stop_slots(slots).await;
    });
}

/// A panic in the check ends its call `Unknown`, as a handler's does; with
/// `HandlerPanics::Propagate` it stops the slots.
#[test]
fn a_check_that_panics_lets_nobody_in() {
    rt::block_on(async {
        for mode in [HandlerPanics::Answer, HandlerPanics::Propagate] {
            let (slots, addrs, seen) = start(move |server| server.handler_panics(mode)).await;
            let mut h2 = connect(addrs[0]).await;
            let answer = ask(&mut h2, &[("x-user", "ann"), ("x-wait", "panic")]).await;
            assert_eq!(answer.code(), Code::Unknown);
            assert_eq!(seen.counts(), [1, 0, 0, 0]);
            if mode == HandlerPanics::Propagate {
                let ended = rt::timeout(SOON, slots).await.expect("the slots stop");
                assert!(ended.unwrap_err().to_string().contains("panicked"));
            } else {
                assert_eq!(ask(&mut h2, &[("x-user", "ann")]).await.code(), Code::Ok);
                drop(h2);
                stop_slots(slots).await;
            }
        }
    });
}

/// A second check would drop the first: the server doesn't start.
#[test]
fn a_second_check_is_a_config_error() {
    rt::test(|| async {
        let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let twice = Server::builder()
            // In use: the mistake is found before it is bound.
            .listen(held.local_addr().unwrap())
            .authenticate(ByHeader(Arc::default()))
            .authenticate(ByHeader(Arc::default()))
            .fallback(WhoAmI(String::new(), Arc::default()))
            .serve();
        match twice.await {
            Err(Error::Config(message)) => assert!(message.contains("authenticate"), "{message}"),
            other => panic!("expected Error::Config, got {other:?}"),
        }
    });
}

/// An interceptor as the check: its changes to the metadata and extensions
/// reach the handler on another slot, and it sees the call's deadline. An
/// async function is a check too.
#[test]
fn interceptors_and_functions_are_checks() {
    fn intercept(mut request: Request<()>) -> Result<Request<()>, Status> {
        if request.metadata().get("x-user").is_none() {
            return Err(Status::permission_denied("no user"));
        }
        assert!(request.deadline().is_some(), "the call has one");
        request.extensions_mut().insert(User("known".to_owned()));
        let note = MetadataValue::from_static(" (noted)");
        request.metadata_mut().insert("x-note", note);
        Ok(request)
    }
    async fn anyone(request: &mut RequestHead<'_>) -> Result<(), Status> {
        assert_eq!(request.method(), http::Method::POST);
        assert_eq!(request.path(), "/test.Any/Call");
        assert_eq!(request.uri().path(), request.path());
        assert_eq!(request.authority(), Some("test"));
        assert!(request.remote_addr().is_some() && request.local_addr().is_some());
        assert!(request.auth_info().is_some());
        #[cfg(feature = "tls")]
        assert!(request.peer_certs().is_none());
        assert!(request.extensions().get::<User>().is_none());
        request.extensions_mut().insert(User("anyone".to_owned()));
        Ok(())
    }
    rt::test(|| async {
        let make = |slot: u32, server: Server| {
            server
                .route_by(HashPlacement::new(2), shard_router)
                .fallback(WhoAmI(format!("slot {slot}"), Arc::default()))
        };
        let (slots, addrs) = on_own_ports(2, move |slot| {
            let server = Server::builder().authenticate(InterceptorLayer::new(intercept));
            make(slot.id().get(), server)
        })
        .await;
        let mut h2 = connect(addrs[0]).await;
        let timeout = ("grpc-timeout", "5S");
        let answer = ask(&mut h2, &[("x-user", "ann"), timeout]).await;
        assert_eq!(answer.status().message(), "slot 1 known (noted)");
        assert_eq!(
            ask(&mut h2, &[timeout]).await.code(),
            Code::PermissionDenied
        );
        drop(h2);
        stop_slots(slots).await;

        let (slots, addrs) = on_own_ports(2, move |slot| {
            make(slot.id().get(), Server::builder().authenticate(anyone))
        })
        .await;
        let mut h2 = connect(addrs[0]).await;
        assert_eq!(ask(&mut h2, &[]).await.status().message(), "slot 1 anyone");
        drop(h2);
        stop_slots(slots).await;
    });
}

/// A check can be tried on a head alone, without a server or a connection.
#[test]
fn a_check_runs_outside_a_server() {
    fn intercept(mut request: Request<()>) -> Result<Request<()>, Status> {
        assert!(request.deadline().is_none(), "nothing set one");
        request.extensions_mut().insert(User("known".to_owned()));
        Ok(request)
    }
    rt::block_on(async {
        let request = request("/test.Any/Call", &[("x-user", "ann")]);
        let (mut parts, ()) = request.into_parts();
        let mut head = RequestHead::new(&mut parts);
        assert!(head.remote_addr().is_none() && head.auth_info().is_none());
        ByHeader(Arc::default())
            .authenticate(&mut head)
            .await
            .unwrap();
        assert_eq!(head.extensions().get(), Some(&User("ann".to_owned())));
        let interceptor = InterceptorLayer::new(intercept);
        interceptor.authenticate(&mut head).await.unwrap();
        assert_eq!(parts.extensions.get(), Some(&User("known".to_owned())));
        assert!(parts.headers.contains_key("x-user"));
    });
    let server = Server::builder().authenticate(ByHeader(Arc::default()));
    assert!(format!("{server:?}").contains("Authenticate"));
}

/// Across a bridge: the identity goes along, and a call checked where it
/// arrived isn't checked again. From a server without a check, the far one
/// checks it, before its router.
#[test]
fn a_call_that_crosses_a_bridge_is_checked_once() {
    rt::test(|| async {
        for near_checks in [true, false] {
            let link = ServerBridge::new();
            let (near, far) = (Arc::<Seen>::default(), Arc::<Seen>::default());
            let (of_near, of_far) = (near.clone(), far.clone());
            let far_link = link.clone();
            let (control, _) = on_slots(1, move |_slot, server| {
                let server = server
                    .shutdown_grace(Duration::from_millis(50))
                    .bridge(&far_link);
                checked(server, 1, "control".to_owned(), &of_far)
            })
            .await;
            let (data, addr) = on_slots(1, move |_slot, server| {
                let mut server = server.route(|_: &RouteRequest| Route::Bridge).bridge(&link);
                if near_checks {
                    server = server.authenticate(ByHeader(of_near.clone()));
                }
                server.fallback(WhoAmI("data".to_owned(), of_near.clone()))
            })
            .await;
            let mut h2 = connect(addr).await;
            let answer = ask(&mut h2, &[("x-user", "ann")]).await;
            assert_eq!(answer.status().message(), "control ann");
            let checks = [&near, &far].map(|seen| seen.checked.load(Ordering::SeqCst));
            assert_eq!(checks, if near_checks { [1, 0] } else { [0, 1] });

            assert_eq!(ask(&mut h2, &[]).await.code(), Code::Unauthenticated);
            let far_routed = far.routed.load(Ordering::SeqCst);
            assert_eq!(far_routed, 1, "the refused call isn't routed there");
            drop(h2);
            stop_slots(data).await;
            stop_slots(control).await;
        }
    });
}

/// Calls translated from HTTP/1.1 are checked too.
#[cfg(feature = "http1")]
#[test]
fn calls_over_http1_are_checked() {
    rt::test(|| async {
        let seen = Arc::<Seen>::default();
        let server = http1_serving::server().authenticate(ByHeader(seen.clone()));
        let server = crate::common::start(
            crate::common::script::script(|mut call: Call| async move {
                Status::ok(call.extensions_mut().get::<User>().unwrap().0.clone())
            }),
            server,
        )
        .await;
        for (user, says) in [
            ("x-user: ann\r\n", "grpc-message: ann"),
            ("", "grpc-status: 16"),
        ] {
            let answer = http1_serving::ask_with(server.addr, user).await;
            assert!(answer.contains(says), "{answer}");
        }
        assert_eq!(seen.checked.load(Ordering::SeqCst), 2);
        // A client that goes away ends the wait, and so the check.
        let waits = http1_serving::ask_with(server.addr, "x-wait: forever\r\n");
        assert!(
            rt::timeout(Duration::from_millis(100), waits)
                .await
                .is_err()
        );
        reaches(&seen.checked, 3).await;
        reaches(&seen.dropped, 1).await;
        server.shutdown().await;
    });
}

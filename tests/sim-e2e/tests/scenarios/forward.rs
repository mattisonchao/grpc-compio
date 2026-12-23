//! Forwarding on compio-sim (`Server::remote_calls`): a front server on one
//! machine whose placement says an owner server on another machine owns
//! every key. Clients that don't follow redirects get their calls, of every
//! kind, forwarded and answered by the owner; the owner crashing mid-stream,
//! the client's deadline and cancellation, and two servers that send each
//! other's keys back and forth all end every call, and the right way.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use compio_sim::process::Process;
use compio_sim::{machine, process};
use futures_util::{StreamExt, stream};
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::routing::{Lookup, Placement, RemoteTarget, RouteKey};
use grpc_compio::rt;
use grpc_compio::server::{
    Call, Grpc, NamedService, RemoteCalls, RequestHead, Server, Service, Slot,
};
use grpc_compio::{Code, Request, Response, Status};

use crate::placements::shard_router;

const PORT: u16 = 7300;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
    #[prost(int64, tag = "2")]
    value: i64,
}

type Codec = ProstCodec<Msg, Msg>;

fn text(text: &str) -> Msg {
    Msg {
        text: text.into(),
        value: 0,
    }
}

/// `Hold` and `Endless` handlers that started, and that were dropped.
#[derive(Default)]
struct Held {
    started: AtomicUsize,
    gone: AtomicUsize,
}

struct Guard(Arc<Held>);

impl Guard {
    fn new(held: &Arc<Held>) -> Self {
        held.started.fetch_add(1, Ordering::SeqCst);
        Guard(held.clone())
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.gone.fetch_add(1, Ordering::SeqCst);
    }
}

/// Answers as `who`: `Echo` (unary), `Count` (client stream), `Repeat`
/// (`value` messages), `Chat` (echoes a bidirectional stream), `Hold` (never
/// answers) and `Endless` (streams without end).
struct Svc {
    who: &'static str,
    held: Arc<Held>,
}

impl NamedService for Svc {
    const NAME: &'static str = "fw.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let (who, held) = (self.who, self.held.clone());
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/fw.Svc/Echo" => {
                grpc.unary(call, move |req: Request<Msg>| async move {
                    Ok(Response::new(text(&format!(
                        "{who}:{}",
                        req.into_inner().text
                    ))))
                })
                .await
            }
            "/fw.Svc/Count" => {
                grpc.client_streaming(call, move |req: Request<Streaming<Msg>>| async move {
                    let mut messages = req.into_inner();
                    let mut n = 0;
                    while messages.message().await?.is_some() {
                        n += 1;
                    }
                    Ok(Response::new(text(&format!("{who}:{n}"))))
                })
                .await
            }
            "/fw.Svc/Repeat" => {
                grpc.server_streaming(call, move |req: Request<Msg>| async move {
                    let all = (0..req.into_inner().value).map(move |value| {
                        Ok(Msg {
                            text: who.into(),
                            value,
                        })
                    });
                    Ok(Response::new(Box::pin(stream::iter(all))))
                })
                .await
            }
            "/fw.Svc/Chat" => {
                grpc.streaming(call, move |req: Request<Streaming<Msg>>| async move {
                    let echoed = req
                        .into_inner()
                        .map(move |msg| msg.map(|msg| text(&format!("{who}:{}", msg.text))));
                    Ok(Response::new(Box::pin(echoed)))
                })
                .await
            }
            "/fw.Svc/Hold" => {
                grpc.unary(call, move |_req: Request<Msg>| async move {
                    let _guard = Guard::new(&held);
                    std::future::pending::<Result<Response<Msg>, Status>>().await
                })
                .await
            }
            "/fw.Svc/Endless" => {
                grpc.server_streaming(call, move |_req: Request<Msg>| async move {
                    let guard = Guard::new(&held);
                    let all = stream::unfold((guard, 0), move |(guard, value)| async move {
                        rt::sleep(Duration::from_millis(10)).await;
                        let msg = Msg {
                            text: who.into(),
                            value,
                        };
                        Some((Ok(msg), (guard, value + 1)))
                    });
                    Ok(Response::new(Box::pin(all)))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// Sends every key to the server at `0`, or keeps it without.
#[derive(Clone)]
struct To(Option<RemoteTarget>);

impl Placement for To {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        match &self.0 {
            Some(target) => Lookup::Remote(target.clone()),
            None => Lookup::Here,
        }
    }
}

fn target(ip: IpAddr) -> RemoteTarget {
    RemoteTarget::new(SocketAddr::new(ip, PORT).to_string().parse().unwrap())
}

/// A token that isn't `Bearer good` is refused; no token is let through.
async fn check_token(head: &mut RequestHead<'_>) -> Result<(), Status> {
    match head.headers().get("authorization") {
        Some(token) if token != "Bearer good" => Err(Status::unauthenticated("bad token")),
        _ => Ok(()),
    }
}

/// A machine of its own, with a process serving `Svc` as `who` on [`PORT`],
/// sending every key to `to`, forwarding as `mode` says.
fn serve(
    who: &'static str,
    held: &Arc<Held>,
    to: impl Fn() -> To + Send + Sync + 'static,
    mode: RemoteCalls,
) -> (Process, IpAddr) {
    let dc = machine::add_datacenter();
    let host = machine::add(who, dc);
    let (held, to) = (held.clone(), Arc::new(to));
    let process = process::Builder::new(who).machine(host).spawn(move || {
        let (held, to) = (held.clone(), to.clone());
        async move {
            let slot = Slot::new(who)
                .add_server(move |_slot| {
                    Server::builder()
                        .listen(SocketAddr::from(([0, 0, 0, 0], PORT)))
                        .route_by(to(), shard_router)
                        .remote_calls(mode)
                        .authenticate(check_token)
                        .add_service(Svc {
                            who,
                            held: held.clone(),
                        })
                })
                .serve();
            slot.ready().await.expect("the server starts");
            // Serves until the process is killed.
            let _ = slot.await;
        }
    });
    (process, host.ip())
}

fn client(ip: IpAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{}", SocketAddr::new(ip, PORT))).unwrap();
    Client::new(endpoint.connect_lazy())
}

fn keyed<T>(message: T) -> Request<T> {
    let mut req = Request::new(message);
    req.metadata_mut().insert("shard-id", "7".parse().unwrap());
    req.set_timeout(Duration::from_secs(10));
    req
}

/// An owner, and a front that sends every key to it.
fn pair(held: &Arc<Held>) -> (Process, IpAddr, IpAddr) {
    let (owner, owner_ip) = serve("owner", held, || To(None), RemoteCalls::Auto);
    let to = target(owner_ip);
    let (_, front_ip) = serve(
        "front",
        held,
        move || To(Some(to.clone())),
        RemoteCalls::Auto,
    );
    (owner, owner_ip, front_ip)
}

/// Calls the front until it answers: the servers start in the background.
async fn echo_when_up(client: &Client<Channel>) -> Msg {
    for _ in 0..100 {
        if let Ok(reply) = client
            .unary(keyed(text("up")), "/fw.Svc/Echo", Codec::default())
            .await
        {
            return reply.into_inner();
        }
        rt::sleep(Duration::from_millis(100)).await;
    }
    panic!("the front never answered");
}

async fn reach(counter: &AtomicUsize, n: usize) {
    for _ in 0..500 {
        if counter.load(Ordering::SeqCst) >= n {
            return;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("{} handlers, not {n}", counter.load(Ordering::SeqCst));
}

#[test]
fn calls_of_every_kind_are_forwarded_to_the_owner() {
    rt::test(|| async {
        let held = Arc::new(Held::default());
        let (_owner, owner_ip, front_ip) = pair(&held);
        let client = client(front_ip);
        assert_eq!(echo_when_up(&client).await.text, "owner:up");

        let messages = stream::iter((0..5).map(|_| text("m")));
        let counted = client
            .client_streaming(keyed(messages), "/fw.Svc/Count", Codec::default())
            .await
            .unwrap();
        assert_eq!(counted.into_inner().text, "owner:5");

        let ask = Msg {
            text: String::new(),
            value: 4,
        };
        let mut repeated = client
            .server_streaming(keyed(ask), "/fw.Svc/Repeat", Codec::default())
            .await
            .unwrap()
            .into_inner();
        let mut n = 0;
        while let Some(msg) = repeated.message().await.unwrap() {
            assert_eq!((msg.text.as_str(), msg.value), ("owner", n));
            n += 1;
        }
        assert_eq!(n, 4);

        let said = stream::iter(["a", "b"].map(text));
        let mut chat = client
            .streaming(keyed(said), "/fw.Svc/Chat", Codec::default())
            .await
            .unwrap()
            .into_inner();
        let mut heard = Vec::new();
        while let Some(msg) = chat.message().await.unwrap() {
            heard.push(msg.text);
        }
        assert_eq!(heard, ["owner:a", "owner:b"]);

        // A client that follows redirects is redirected, not forwarded.
        let mut opted = keyed(text("o"));
        opted
            .metadata_mut()
            .insert("grpc-compio-redirect", "1".parse().unwrap());
        let status = client
            .unary(opted, "/fw.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        let to = RemoteTarget::from_status(&status).expect("a redirect");
        assert_eq!(
            to.addr().as_str(),
            SocketAddr::new(owner_ip, PORT).to_string()
        );

        // The owner checks the token again.
        let mut bad = keyed(text("t"));
        bad.metadata_mut()
            .insert("authorization", "Bearer bad".parse().unwrap());
        let status = client
            .unary(bad, "/fw.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unauthenticated, "{status:?}");
    });
}

#[test]
fn the_owner_crashing_mid_stream_fails_the_call_and_its_restart_serves_again() {
    rt::test(|| async {
        let held = Arc::new(Held::default());
        let (owner, _, front_ip) = pair(&held);
        let client = client(front_ip);
        echo_when_up(&client).await;
        let mut endless = client
            .server_streaming(keyed(Msg::default()), "/fw.Svc/Endless", Codec::default())
            .await
            .unwrap()
            .into_inner();
        for value in 0..3 {
            assert_eq!(endless.message().await.unwrap().unwrap().value, value);
        }
        process::kill(owner);
        let ended = rt::timeout(Duration::from_secs(5), async {
            loop {
                match endless.message().await {
                    Ok(Some(_)) => continue,
                    other => return other,
                }
            }
        })
        .await
        .expect("the forwarded stream ends once the owner is gone");
        let status = ended.expect_err("the stream fails");
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");

        process::restart(owner);
        assert_eq!(echo_when_up(&client).await.text, "owner:up");
    });
}

#[test]
fn the_deadline_and_a_cancel_end_the_call_at_the_owner() {
    rt::test(|| async {
        let held = Arc::new(Held::default());
        let (_owner, _, front_ip) = pair(&held);
        let client = client(front_ip);
        echo_when_up(&client).await;

        let mut req = keyed(text("x"));
        req.set_timeout(Duration::from_millis(300));
        let started = rt::now();
        let status = client
            .unary(req, "/fw.Svc/Hold", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
        assert!(rt::now() - started < Duration::from_secs(1));
        reach(&held.gone, 1).await;

        let held_call = client.clone();
        let task = rt::spawn(async move {
            let _ = held_call
                .unary(keyed(text("x")), "/fw.Svc/Hold", Codec::default())
                .await;
        });
        reach(&held.started, 2).await;
        drop(task);
        reach(&held.gone, 2).await;
    });
}

#[test]
fn two_servers_sending_keys_to_each_other_end_in_a_redirect() {
    rt::test(|| async {
        let held = Arc::new(Held::default());
        // Each sends every key to the other, and forwards every call.
        let ips: Arc<std::sync::OnceLock<(IpAddr, IpAddr)>> = Arc::default();
        let (a_ips, b_ips) = (ips.clone(), ips.clone());
        let (_, a) = serve(
            "left",
            &held,
            move || To(a_ips.get().map(|(_, b)| target(*b))),
            RemoteCalls::Forward,
        );
        let (_, b) = serve(
            "right",
            &held,
            move || To(b_ips.get().map(|(a, _)| target(*a))),
            RemoteCalls::Forward,
        );
        ips.set((a, b)).expect("set once");
        let client = client(a);
        let status = loop {
            match client
                .unary(keyed(text("x")), "/fw.Svc/Echo", Codec::default())
                .await
            {
                Err(status) if RemoteTarget::from_status(&status).is_some() => break status,
                _ => rt::sleep(Duration::from_millis(100)).await,
            }
        };
        assert_eq!(status.code(), Code::Unavailable);
        assert!(status.message().contains("forwarded here"), "{status:?}");
        let to = RemoteTarget::from_status(&status).unwrap();
        assert_eq!(to.addr().as_str(), SocketAddr::new(a, PORT).to_string());
    });
}

//! Slot lanes on compio-sim: slots that each serve two
//! ports. Calls made while the server starts, for a key another slot owns,
//! end within their deadline (OK, or `Unavailable` before it listens) and
//! never hang; once it serves, each runs on its owner slot's server of the
//! port it came in on. A shutdown with a grace ends calls that never
//! finish, on both ports, and the server stops.

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use compio_sim::{machine, process};
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{
    Call, Grpc, NamedService, Server, Service, SlotContext, Slots, SlotsHandle,
};
use grpc_compio::{Code, Request, Response, Status};

use crate::placements::{HashPlacement, shard_router};

/// The two ports every slot serves.
const PORTS: [u16; 2] = [7000, 7001];

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The answer: the slot and port that ran the call.
    #[prost(string, tag = "1")]
    ran_on: String,
}

type Codec = ProstCodec<Msg, Msg>;

/// Names where it runs; `Sleep` never ends.
struct Where(String);

impl NamedService for Where {
    const NAME: &'static str = "test.Where";
}

impl Service for Where {
    async fn call(&self, call: Call) -> Status {
        let ran_on = self.0.clone();
        let sleep = call.path().ends_with("/Sleep");
        Grpc::new(Codec::default())
            .unary(call, move |_req: Request<Msg>| async move {
                if sleep {
                    std::future::pending::<()>().await;
                }
                Ok(Response::new(Msg { ran_on }))
            })
            .await
    }
}

/// Starts the two-slot, two-port server on a machine of its own; the
/// server, once started, goes to `running`.
fn start(running: &Rc<RefCell<Option<SlotsHandle>>>) -> std::net::IpAddr {
    let dc = machine::add_datacenter();
    let host = machine::add("lanes", dc);
    let running = running.clone();
    process::Builder::new("lanes")
        .machine(host)
        .cores(2)
        .spawn(move || {
            let running = running.clone();
            async move {
                let serve = |port: u16| {
                    move |slot: SlotContext| {
                        Server::builder()
                            .listen(SocketAddr::from(([0, 0, 0, 0], port)))
                            .route_by(HashPlacement::new(slot.count()), shard_router)
                            .add_service(Where(format!("{}/{port}", slot.id())))
                    }
                };
                let server = Slots::new("lanes", 2)
                    .add_server(serve(PORTS[0]))
                    .add_server(serve(PORTS[1]))
                    .serve();
                server.ready().await.expect("the slots serve");
                *running.borrow_mut() = Some(server);
            }
        });
    host.ip()
}

fn client(ip: std::net::IpAddr, port: u16) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{}", SocketAddr::new(ip, port))).unwrap();
    Client::new(endpoint.connect_lazy())
}

/// A call to `method` for `key`, with a deadline of `deadline`.
async fn ask(
    client: &Client<Channel>,
    method: &str,
    key: u64,
    deadline: Duration,
) -> Result<String, Code> {
    let mut req = Request::new(Msg::default());
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    req.set_timeout(deadline);
    client
        .unary(req, &format!("/test.Where/{method}"), Codec::default())
        .await
        .map(|reply| reply.into_inner().ran_on)
        .map_err(|status| status.code())
}

/// A key slot 1 owns.
fn key_on_one() -> u64 {
    (0..)
        .find(|&key| HashPlacement::new(2).owner(key).get() == 1)
        .unwrap()
}

#[test]
fn hand_offs_while_the_slots_start_end_in_time_then_stay_on_their_port() {
    rt::test(|| async {
        let running = Rc::new(RefCell::new(None));
        let ip = start(&running);
        let key = key_on_one();
        let deadline = Duration::from_millis(500);
        // From the very start: every call ends within its deadline.
        for port in PORTS {
            let client = client(ip, port);
            for _ in 0..4 {
                let started = rt::now();
                let ended = rt::timeout(deadline * 4, ask(&client, "Ask", key, deadline))
                    .await
                    .expect("a call during start-up never hangs");
                assert!(rt::now() - started <= deadline * 2);
                match ended {
                    Ok(ran_on) => assert_eq!(ran_on, format!("1/{port}")),
                    Err(code) => assert!(
                        matches!(code, Code::Unavailable | Code::DeadlineExceeded),
                        "{code:?}"
                    ),
                }
                rt::sleep(Duration::from_millis(20)).await;
            }
        }
        // Once it serves, every call runs on the owner, on its own port.
        while running.borrow().is_none() {
            rt::sleep(Duration::from_millis(10)).await;
        }
        for port in PORTS {
            let client = client(ip, port);
            for _ in 0..4 {
                let ran_on = ask(&client, "Ask", key, Duration::from_secs(5)).await;
                assert_eq!(ran_on, Ok(format!("1/{port}")));
            }
        }
        let server = running.borrow_mut().take().expect("started");
        server.shutdown();
        rt::timeout(Duration::from_secs(30), server)
            .await
            .expect("the server stops")
            .unwrap();
    });
}

#[test]
fn a_shutdown_with_a_grace_ends_calls_on_every_port() {
    rt::test(|| async {
        let running = Rc::new(RefCell::new(None));
        let ip = start(&running);
        while running.borrow().is_none() {
            rt::sleep(Duration::from_millis(10)).await;
        }
        let key = key_on_one();
        let calls: Vec<_> = PORTS
            .map(|port| {
                let client = client(ip, port);
                rt::spawn(
                    async move { ask(&client, "Sleep", key, Duration::from_secs(3600)).await },
                )
            })
            .into_iter()
            .collect();
        rt::sleep(Duration::from_millis(200)).await;
        let server = running.borrow_mut().take().expect("started");
        server.shutdown_with_grace(Duration::from_millis(100));
        rt::timeout(Duration::from_secs(5), server)
            .await
            .expect("the shutdown ends at its grace")
            .unwrap();
        for call in calls {
            let ended = rt::timeout(Duration::from_secs(5), call)
                .await
                .expect("the call ends")
                .unwrap();
            assert!(
                matches!(ended, Err(Code::Cancelled | Code::Unavailable)),
                "{ended:?}"
            );
        }
    });
}

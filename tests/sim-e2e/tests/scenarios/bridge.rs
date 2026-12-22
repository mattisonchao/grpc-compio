//! A bridge on compio-sim: a data group of two slots on one port, and a
//! control group of one slot on another, in one process. Control calls
//! made on the data port cross the bridge to the control slot. Whichever
//! end stops first, with calls crossing that never finish, every call ends
//! and both ends stop: nothing about the bridge gets a slot stuck.

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use compio_sim::{machine, process};
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{Route, RouteRequest};
use grpc_compio::rt;
use grpc_compio::server::{
    Call, Grpc, NamedService, Server, ServerBridge, Service, Slot, SlotHandle, Slots, SlotsHandle,
};
use grpc_compio::{Code, Request, Response, Status};

use crate::placements::{HashPlacement, shard_router};

const DATA_PORT: u16 = 7200;
const CONTROL_PORT: u16 = 7201;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The answer: the end and slot that ran the call.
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

/// The control service: the same as [`Where`], under another name.
struct Control(Where);

impl NamedService for Control {
    const NAME: &'static str = "test.Control";
}

impl Service for Control {
    async fn call(&self, call: Call) -> Status {
        self.0.call(call).await
    }
}

/// The data port's router: control calls cross the bridge.
fn data_router(req: &RouteRequest<'_>) -> Route {
    match req.service() {
        "test.Control" => Route::Bridge,
        _ => shard_router(req),
    }
}

/// The two ends, once started.
#[derive(Default)]
struct Ends {
    data: Option<SlotsHandle>,
    control: Option<SlotHandle>,
}

/// Starts both ends on a machine of their own; they go to `running` once
/// started.
fn start(running: &Rc<RefCell<Ends>>) -> std::net::IpAddr {
    let dc = machine::add_datacenter();
    let host = machine::add("bridged", dc);
    let running = running.clone();
    process::Builder::new("bridged")
        .machine(host)
        .cores(3)
        .spawn(move || {
            let running = running.clone();
            async move {
                let link = ServerBridge::new().label("data-to-control");
                let control_link = link.clone();
                let control = Slot::new("control")
                    .add_server(move |slot| {
                        Server::builder()
                            .listen(SocketAddr::from(([0, 0, 0, 0], CONTROL_PORT)))
                            .shutdown_grace(Duration::from_millis(100))
                            .bridge(&control_link)
                            .add_service(Control(Where(format!("control/{}", slot.id()))))
                    })
                    .serve();
                control.ready().await.expect("the control end starts");
                let data = Slots::new("data", 2)
                    .add_server(move |slot| {
                        Server::builder()
                            .listen(SocketAddr::from(([0, 0, 0, 0], DATA_PORT)))
                            .shutdown_grace(Duration::from_millis(100))
                            .route_by(HashPlacement::new(slot.count()), data_router)
                            .bridge(&link)
                            .add_service(Where(format!("data/{}", slot.id())))
                    })
                    .serve();
                data.ready().await.expect("the data end starts");
                let mut ends = running.borrow_mut();
                ends.control = Some(control);
                ends.data = Some(data);
            }
        });
    host.ip()
}

fn client(ip: std::net::IpAddr, port: u16) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{}", SocketAddr::new(ip, port))).unwrap();
    Client::new(endpoint.connect_lazy())
}

/// A call to `path` with a deadline of `deadline`.
async fn ask(client: &Client<Channel>, path: &str, deadline: Duration) -> Result<String, Code> {
    let mut req = Request::new(Msg::default());
    req.metadata_mut().insert("shard-id", "7".parse().unwrap());
    req.set_timeout(deadline);
    client
        .unary(req, path, Codec::default())
        .await
        .map(|reply| reply.into_inner().ran_on)
        .map_err(|status| status.code())
}

/// Starts both ends and waits until they serve.
async fn started() -> (std::net::IpAddr, Rc<RefCell<Ends>>) {
    let running = Rc::new(RefCell::new(Ends::default()));
    let ip = start(&running);
    while running.borrow().data.is_none() {
        rt::sleep(Duration::from_millis(10)).await;
    }
    (ip, running)
}

/// Calls that cross the bridge and never finish, started on the data port.
fn held_calls(ip: std::net::IpAddr) -> Vec<rt::JoinHandle<Result<String, Code>>> {
    (0..3)
        .map(|_| {
            let client = client(ip, DATA_PORT);
            rt::spawn(async move {
                ask(&client, "/test.Control/Sleep", Duration::from_secs(3600)).await
            })
        })
        .collect()
}

/// Waits for `calls` to end, each with a status that isn't OK.
async fn all_end(calls: Vec<rt::JoinHandle<Result<String, Code>>>) {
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
}

/// Stops `server` with its grace, which must not take long.
async fn stop<N>(server: SlotsHandle<(), N>) {
    server.shutdown();
    rt::timeout(Duration::from_secs(5), server)
        .await
        .expect("the end stops; no slot is stuck")
        .unwrap();
}

#[test]
fn the_control_end_stopping_mid_call_gets_no_slot_stuck() {
    rt::test(|| async {
        let (ip, running) = started().await;
        let data_client = client(ip, DATA_PORT);
        let crossed = ask(&data_client, "/test.Control/Ask", Duration::from_secs(5)).await;
        assert_eq!(crossed, Ok("control/0".to_owned()));
        let calls = held_calls(ip);
        rt::sleep(Duration::from_millis(200)).await;
        // The control end stops under the calls that crossed to it.
        let control = running.borrow_mut().control.take().expect("started");
        stop(control).await;
        all_end(calls).await;
        // The data end isn't stuck: data calls run, control calls fail at
        // once, and it stops.
        let data = ask(&data_client, "/test.Where/Ask", Duration::from_secs(5)).await;
        assert!(data.is_ok_and(|ran_on| ran_on.starts_with("data/")));
        let started = rt::now();
        let crossed = ask(&data_client, "/test.Control/Ask", Duration::from_secs(5)).await;
        assert_eq!(crossed, Err(Code::Unavailable));
        assert!(rt::now() - started < Duration::from_secs(1));
        let data = running.borrow_mut().data.take().expect("started");
        stop(data).await;
    });
}

#[test]
fn stopping_the_data_end_then_the_control_end_is_clean() {
    rt::test(|| async {
        let (ip, running) = started().await;
        let calls = held_calls(ip);
        rt::sleep(Duration::from_millis(200)).await;
        let data = running.borrow_mut().data.take().expect("started");
        stop(data).await;
        let control = running.borrow_mut().control.take().expect("started");
        stop(control).await;
        all_end(calls).await;
    });
}

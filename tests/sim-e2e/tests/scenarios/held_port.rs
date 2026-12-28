//! A server started on a port another process still holds, as a server
//! killed a moment ago holds its ports while the kernel tears its io_uring
//! ring down: the new one waits for the port, up to a second, alone and on
//! slots. Let go within that, the port is the new server's; held longer,
//! the start fails with `Error::Bind`.

use std::cell::RefCell;
use std::net::{IpAddr, SocketAddr};
use std::rc::Rc;
use std::time::Duration;

use compio_sim::{machine, process, rand};
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{
    Call, Grpc, Listener, ListenerOptions, NamedService, Server, Service, Slots,
};
use grpc_compio::{Code, Request, Response, Status, rt};

const PORT: u16 = 7400;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    said: String,
}

type Codec = ProstCodec<Msg, Msg>;

/// The new server's service.
struct Hello;

impl NamedService for Hello {
    const NAME: &'static str = "test.Hello";
}

impl Service for Hello {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(Codec::default())
            .unary(call, |_req: Request<Msg>| async {
                Ok(Response::new(Msg { said: "new".into() }))
            })
            .await
    }
}

/// How the new server runs.
#[derive(Clone, Copy, Debug)]
enum How {
    Alone,
    OnSlots,
}

/// How the new server ended, once it did, as text.
type Ended = Rc<RefCell<Option<String>>>;

/// On a machine of their own: an old process that holds `PORT` with a
/// listener (with `SO_REUSEPORT`, as slots bind it) for `held`, and a new
/// server started on the port just after the old process bound it.
fn start(how: How, held: Duration, ended: &Ended) -> IpAddr {
    let host = machine::add("restarted", machine::add_datacenter());
    let addr = SocketAddr::from(([0, 0, 0, 0], PORT));
    process::Builder::new("old")
        .machine(host)
        .spawn(move || async move {
            let options = ListenerOptions::new().reuse_port(true);
            let listener = Listener::bind(addr, options)
                .await
                .expect("the old one binds");
            rt::sleep(held).await;
            drop(listener);
        });
    let ended = ended.clone();
    process::Builder::new("new")
        .machine(host)
        .cores(2)
        .spawn(move || {
            let ended = ended.clone();
            async move {
                // Once the old process holds the port.
                rt::sleep(Duration::from_millis(1)).await;
                let served = match how {
                    How::Alone => {
                        Server::builder()
                            .listen(addr)
                            .add_service(Hello)
                            .serve()
                            .await
                    }
                    How::OnSlots => {
                        Slots::new("api", 2)
                            .add_server(move |_slot| {
                                Server::builder().listen(addr).add_service(Hello)
                            })
                            .serve()
                            .await
                    }
                };
                *ended.borrow_mut() = Some(format!("{served:?}"));
            }
        });
    host.ip()
}

#[test]
fn a_port_let_go_within_a_second_is_the_new_servers() {
    rt::test(|| async {
        for how in [How::Alone, How::OnSlots] {
            let held = Duration::from_millis(rand::range(0..900u64));
            let ended = Ended::default();
            let ip = start(how, held, &ended);
            let started = rt::now();
            // Calls fail until the old process lets go and the new server
            // binds; then it answers. A connection each: one the old
            // listener took would never be served.
            let reply = loop {
                let endpoint = Endpoint::from_shared(format!("http://{ip}:{PORT}")).unwrap();
                let client = Client::new(endpoint.connect_lazy());
                let mut req = Request::new(Msg::default());
                req.set_timeout(Duration::from_millis(200));
                match client.unary(req, "/test.Hello/Hi", Codec::default()).await {
                    Ok(reply) => break reply.into_inner(),
                    Err(status) => {
                        assert!(
                            matches!(status.code(), Code::Unavailable | Code::DeadlineExceeded),
                            "{how:?}: {status:?}"
                        );
                        assert!(
                            rt::now() - started < held + Duration::from_secs(1),
                            "{how:?}: not serving {held:?} after the old process let go"
                        );
                        rt::sleep(Duration::from_millis(5)).await;
                    }
                }
            };
            assert_eq!(reply.said, "new");
            assert_eq!(*ended.borrow(), None, "{how:?}");
        }
    });
}

#[test]
fn a_port_held_past_the_wait_fails_the_start() {
    rt::test(|| async {
        for how in [How::Alone, How::OnSlots] {
            let ended = Ended::default();
            start(how, Duration::from_secs(5), &ended);
            rt::sleep(Duration::from_millis(900)).await;
            assert_eq!(*ended.borrow(), None, "{how:?}: it waits a second");
            rt::sleep(Duration::from_secs(1)).await;
            let ended = ended.borrow().clone();
            let ended = ended.unwrap_or_else(|| panic!("{how:?}: still waiting after 2 s"));
            assert!(
                ended.contains("Bind") && ended.contains("AddrInUse"),
                "{how:?}: {ended}"
            );
        }
    });
}

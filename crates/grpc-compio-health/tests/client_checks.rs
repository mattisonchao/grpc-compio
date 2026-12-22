//! Client-side health checking (gRFC A17) against grpc-compio-health
//! servers: a balanced channel sends calls only to servers that report the
//! configured service `SERVING`, and its connectivity state follows their
//! health.
//!
//! Each test server's reporter also knows a service named after the server
//! (`server-0`, `server-1`), so `Check("server-0")` succeeds only on server
//! 0: that shows which server a call went to.

use std::cell::RefCell;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use grpc_compio::ConnectivityState;
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::rt;
use grpc_compio::server::{Call, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Status};
use grpc_compio_health::{HealthClient, HealthReporter, ServingStatus, client};

/// The service the channels check.
const CHECKED: &str = "echo.Echo";

#[derive(Clone, Default)]
struct Trigger(Rc<RefCell<(bool, Option<Waker>)>>);

impl Trigger {
    fn fire(&self) {
        let mut s = self.0.borrow_mut();
        s.0 = true;
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }

    async fn wait(self) {
        poll_fn(|cx| {
            let mut s = self.0.borrow_mut();
            if s.0 {
                Poll::Ready(())
            } else {
                s.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

struct Running {
    addr: SocketAddr,
    reporter: HealthReporter,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), grpc_compio::transport::Error>>,
}

impl Running {
    async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }

    fn endpoint(&self) -> Endpoint {
        Endpoint::from_shared(format!("http://{}", self.addr)).unwrap()
    }

    fn set(&self, status: ServingStatus) {
        self.reporter.set_service_status(CHECKED, status);
    }
}

/// Serves server `n` with a health service whose `CHECKED` status starts
/// as `status`.
async fn start(n: usize, status: ServingStatus) -> Running {
    let reporter = HealthReporter::new();
    reporter.set_service_status(format!("server-{n}"), ServingStatus::Serving);
    reporter.set_service_status(CHECKED, status);
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let router = Server::builder().add_service(reporter.service().into_server());
    let serving = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    Running {
        addr,
        reporter,
        stop,
        serving,
    }
}

/// A server with no health service at all.
struct Bare;

impl NamedService for Bare {
    const NAME: &'static str = "test.Bare";
}

impl Service for Bare {
    async fn call(&self, _call: Call) -> Status {
        Status::ok("")
    }
}

async fn start_bare() -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let router = Server::builder().add_service(Bare);
    let serving = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    Running {
        addr,
        reporter: HealthReporter::new(),
        stop,
        serving,
    }
}

/// The endpoint, checking `CHECKED` as a service config asks.
fn checked(server: &Running) -> Endpoint {
    let config = format!(r#"{{"healthCheckConfig": {{"serviceName": "{CHECKED}"}}}}"#)
        .parse::<ServiceConfig>()
        .unwrap();
    server
        .endpoint()
        .health_check_service(config.health_check_service_name())
}

/// Which server a call went to: the one that knows `server-<n>`.
async fn went_to(client: &HealthClient<Channel>, n: usize) -> bool {
    client::check(client, &format!("server-{n}")).await.is_ok()
}

/// Waits until the channel is in `want`.
async fn until(channel: &Channel, want: ConnectivityState) {
    rt::timeout(Duration::from_secs(10), async {
        let mut state = channel.state(true);
        while state != want {
            state = channel.wait_for_state_change(state).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the channel never became {want}: {}", channel.state(false)));
}

#[test]
fn calls_go_only_to_healthy_servers() {
    rt::test(|| async {
        let s0 = start(0, ServingStatus::Serving).await;
        let s1 = start(1, ServingStatus::NotServing).await;
        let channel = Channel::balance_list([checked(&s0), checked(&s1)]);
        let client = HealthClient::new(channel.clone());
        until(&channel, ConnectivityState::Ready).await;
        for _ in 0..20 {
            assert!(
                went_to(&client, 0).await,
                "a call went to unhealthy server 1"
            );
        }

        // The servers swap.
        s1.set(ServingStatus::Serving);
        s0.set(ServingStatus::NotServing);
        rt::timeout(Duration::from_secs(10), async {
            while went_to(&client, 0).await {
                rt::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("server 0 stopped getting calls");
        // The update from server 1 may come a little after server 0's.
        rt::timeout(Duration::from_secs(10), async {
            while !went_to(&client, 1).await {
                rt::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("server 1 got calls");
        for _ in 0..20 {
            assert!(
                went_to(&client, 1).await,
                "a call went to unhealthy server 0"
            );
        }

        // Both healthy: calls go to both.
        s0.set(ServingStatus::Serving);
        rt::sleep(Duration::from_millis(100)).await;
        let mut to_0 = 0;
        for _ in 0..20 {
            to_0 += usize::from(went_to(&client, 0).await);
        }
        assert!(0 < to_0 && to_0 < 20, "{to_0} of 20 calls went to server 0");
        drop(client);
        drop(channel);
        s0.shutdown().await;
        s1.shutdown().await;
    });
}

#[test]
fn state_follows_health() {
    rt::test(|| async {
        let server = start(0, ServingStatus::Serving).await;
        let channel = Channel::balance_list([checked(&server)]);
        let client = HealthClient::new(channel.clone());
        until(&channel, ConnectivityState::Ready).await;
        assert!(went_to(&client, 0).await);

        server.set(ServingStatus::NotServing);
        until(&channel, ConnectivityState::TransientFailure).await;
        let err = client::check(&client, "server-0").await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(err.message().contains("NOT_SERVING"), "{}", err.message());

        server.set(ServingStatus::Serving);
        until(&channel, ConnectivityState::Ready).await;
        assert!(went_to(&client, 0).await);

        // A service the server doesn't know is unhealthy too.
        server.reporter.clear_service_status(CHECKED);
        until(&channel, ConnectivityState::TransientFailure).await;
        drop(client);
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn starts_unhealthy_until_serving() {
    rt::test(|| async {
        let server = start(0, ServingStatus::NotServing).await;
        let channel = Channel::balance_list([checked(&server)]);
        let client = HealthClient::new(channel.clone());
        until(&channel, ConnectivityState::TransientFailure).await;
        assert_eq!(
            client::check(&client, "server-0").await.unwrap_err().code(),
            Code::Unavailable
        );
        server.set(ServingStatus::Serving);
        until(&channel, ConnectivityState::Ready).await;
        assert!(went_to(&client, 0).await);
        drop(client);
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn overall_health_with_the_empty_name() {
    rt::test(|| async {
        let server = start(0, ServingStatus::Serving).await;
        let endpoint = server.endpoint().health_check_service(Some(""));
        let channel = Channel::balance_list([endpoint]);
        until(&channel, ConnectivityState::Ready).await;
        server
            .reporter
            .set_service_status("", ServingStatus::NotServing);
        until(&channel, ConnectivityState::TransientFailure).await;
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn a_server_without_the_health_service_counts_as_healthy() {
    rt::test(|| async {
        let server = start_bare().await;
        let channel = Channel::balance_list([checked(&server)]);
        until(&channel, ConnectivityState::Ready).await;
        // The call reaches the server, which doesn't know the method.
        let client = HealthClient::new(channel.clone());
        let err = client::check(&client, "").await.unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        assert_eq!(channel.state(false), ConnectivityState::Ready);
        drop(client);
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn pick_first_does_not_check_health() {
    rt::test(|| async {
        let server = start(0, ServingStatus::NotServing).await;
        let channel = Channel::from_endpoint(checked(&server));
        let client = HealthClient::new(channel.clone());
        assert!(went_to(&client, 0).await);
        assert_eq!(channel.state(false), ConnectivityState::Ready);
        drop(client);
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn health_is_checked_again_on_a_new_connection() {
    rt::test(|| async {
        let server = start(0, ServingStatus::Serving).await;
        let channel = Channel::balance_list([checked(&server)]);
        let client = HealthClient::new(channel.clone());
        until(&channel, ConnectivityState::Ready).await;
        channel.close();
        // Unhealthy while closed: the new connection must learn it.
        server.set(ServingStatus::NotServing);
        until(&channel, ConnectivityState::TransientFailure).await;
        server.set(ServingStatus::Serving);
        until(&channel, ConnectivityState::Ready).await;
        assert!(went_to(&client, 0).await);
        drop(client);
        drop(channel);
        server.shutdown().await;
    });
}

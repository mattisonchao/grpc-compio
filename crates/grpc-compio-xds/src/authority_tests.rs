//! xDS         assert_eq!(answering.seen(), ["answering.example"; 20]);uthority rewriting (gRFC A81), end to end: a route's
//! `auto_host_rewrite` from a trusted server makes each call name the
//! hostname EDS gives the endpoint it goes to, as the backend sees it.
//! Runs on compio and on compio-sim.

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;

use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{
    Call, Grpc, Listener as TcpListener, ListenerOptions, NamedService, Server, Service,
};
use grpc_compio::{Request, Response, Status};
use grpc_compio_health::pb::HealthCheckRequest as Text;

use crate::bootstrap::FEATURE_TRUSTED_XDS_SERVER;
use crate::control_plane::{Scenario, Store};
use crate::lb::{self, LoadStore};
use crate::resolver::XdsResolver;
use crate::testing::*;
use grpc_compio::client::__internal::WithRegistry;
use grpc_compio::client::lb::Policy;

type Codec = ProstCodec<Text, Text>;

/// The authorities a backend saw, in order.
type Seen = Rc<RefCell<Vec<String>>>;

/// Answers with the `:authority` the call named, or fails UNAVAILABLE when
/// `fail` is set; records every authority either way.
struct Who {
    seen: Seen,
    fail: bool,
}

impl NamedService for Who {
    const NAME: &'static str = "test.Who";
}

impl Service for Who {
    async fn call(&self, call: Call) -> Status {
        let authority = call.authority().unwrap_or("-").to_owned();
        self.seen.borrow_mut().push(authority.clone());
        let fail = self.fail;
        Grpc::new(Codec::default())
            .unary(call, move |_req| async move {
                if fail {
                    return Err(Status::unavailable("try another endpoint"));
                }
                Ok(Response::new(Text { service: authority }))
            })
            .await
    }
}

struct Backend {
    addr: SocketAddr,
    seen: Seen,
    stop: Rc<Queue<()>>,
    serving: rt::JoinHandle<Result<(), grpc_compio::transport::Error>>,
}

impl Backend {
    async fn start(fail: bool) -> Backend {
        let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Seen::default();
        let stop = Rc::new(Queue::<()>::default());
        let signal = {
            let stop = stop.clone();
            async move {
                std::future::poll_fn(|cx| stop.poll_pop(cx)).await;
            }
        };
        let who = Who {
            seen: seen.clone(),
            fail,
        };
        let serving = rt::spawn(
            Server::builder()
                .listener(listener)
                .add_service(who)
                .serve_with_shutdown(signal),
        );
        Backend {
            addr,
            seen,
            stop,
            serving,
        }
    }

    fn seen(&self) -> Vec<String> {
        self.seen.borrow().clone()
    }

    async fn shutdown(self) {
        self.stop.close();
        let _ = rt::timeout(WAIT, self.serving).await;
    }
}

/// One route to cluster `c` (with `auto_host_rewrite` if `rewrite` gives
/// it, and retries on UNAVAILABLE), whose endpoints are `endpoints`:
/// (address, hostname).
fn scenario(rewrite: Option<bool>, endpoints: &[(SocketAddr, &str)]) -> Scenario {
    let rewrite = match rewrite {
        Some(r) => format!(r#", "auto_host_rewrite": {r}"#),
        None => String::new(),
    };
    let addresses: Vec<_> = endpoints
        .iter()
        .map(|(a, h)| serde_json::json!({"address": a.to_string(), "hostname": h}))
        .collect();
    let addresses = serde_json::to_string(&addresses).unwrap();
    Scenario::from_json(&format!(
        r#"{{
          "listeners": [{{"name": "svc", "route_config": "rc"}}],
          "route_configs": [{{"name": "rc", "virtual_hosts": [{{"domains": ["*"], "routes": [
            {{"prefix": "/", "cluster": "c",
              "retry": {{"on": "unavailable", "num_retries": 2}}{rewrite}}}
          ]}}]}}],
          "clusters": [{{"name": "c"}}],
          "endpoints": [{{"name": "c", "addresses": {addresses}}}]
        }}"#
    ))
    .unwrap()
}

/// What the backends see for calls over an xDS channel to `svc` (whose
/// own authority is `svc`): the answers of `calls` calls, with the server
/// trusted or not.
async fn answers(scenario: &Scenario, trusted: bool, calls: usize) -> Vec<String> {
    let fake = Fake::serving(Store::from_scenario(scenario)).await;
    let client = if trusted {
        fake.client_with_features(&[FEATURE_TRUSTED_XDS_SERVER])
    } else {
        fake.client()
    };
    let channel = Channel::balance_with(
        Endpoint::from_static("http://svc"),
        WithRegistry::new(
            XdsResolver::new(&client, "xds:///svc").unwrap(),
            lb::registry(Rc::new(LoadStore::default())),
        ),
        Policy::default(),
    );
    let who = Client::new(channel.clone());
    let mut out = Vec::new();
    for _ in 0..calls {
        let call = who.unary(
            Request::new(Text::default()),
            "/test.Who/Am",
            Codec::default(),
        );
        let answer = rt::timeout(WAIT, call).await.expect("in time");
        out.push(answer.unwrap().into_inner().service);
    }
    channel.close();
    fake.shutdown().await;
    out
}

#[test]
fn a_trusted_server_rewrites_to_the_endpoint_hostname() {
    rt::test(|| async {
        let b = Backend::start(false).await;
        let s = scenario(Some(true), &[(b.addr, "backend.example:8443")]);
        assert_eq!(answers(&s, true, 2).await, ["backend.example:8443"; 2]);
        assert_eq!(b.seen(), ["backend.example:8443"; 2]);
        b.shutdown().await;
    });
}

#[test]
fn an_untrusted_server_cannot_rewrite() {
    rt::test(|| async {
        let b = Backend::start(false).await;
        let s = scenario(Some(true), &[(b.addr, "backend.example")]);
        assert_eq!(answers(&s, false, 2).await, ["svc"; 2]);
        b.shutdown().await;
    });
}

#[test]
fn routes_without_auto_host_rewrite_keep_the_channel_authority() {
    rt::test(|| async {
        let b = Backend::start(false).await;
        for rewrite in [None, Some(false)] {
            let s = scenario(rewrite, &[(b.addr, "backend.example")]);
            assert_eq!(answers(&s, true, 1).await, ["svc"], "{rewrite:?}");
        }
        b.shutdown().await;
    });
}

#[test]
fn an_endpoint_without_a_hostname_keeps_the_channel_authority() {
    rt::test(|| async {
        let b = Backend::start(false).await;
        let s = scenario(Some(true), &[(b.addr, "")]);
        assert_eq!(answers(&s, true, 2).await, ["svc"; 2]);
        b.shutdown().await;
    });
}

#[test]
fn a_retry_names_the_hostname_of_its_own_endpoint() {
    rt::test(|| async {
        // Round robin over a backend that fails every call and one that
        // answers: each call that tries the failing one first is retried
        // on the other, and the retry names the other's hostname. Round
        // robin picks only ready endpoints, and the failing one may connect
        // after the first calls, so make enough calls to reach it.
        let failing = Backend::start(true).await;
        let answering = Backend::start(false).await;
        let s = scenario(
            Some(true),
            &[
                (failing.addr, "failing.example"),
                (answering.addr, "answering.example"),
            ],
        );
        assert_eq!(answers(&s, true, 20).await, ["answering.example"; 20]);
        let tried = failing.seen();
        assert!(!tried.is_empty(), "round robin tried the failing backend");
        assert!(tried.iter().all(|a| a == "failing.example"), "{tried:?}");
        assert!(answering.seen().iter().all(|a| a == "answering.example"));
        assert!(answering.seen().len() >= 20);
        failing.shutdown().await;
        answering.shutdown().await;
    });
}

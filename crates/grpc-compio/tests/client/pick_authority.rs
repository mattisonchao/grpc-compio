//! A load balancer that names each attempt's `:authority`
//! ([`Picked::with_authority`]), as xDS authority rewriting does: the server
//! sees the pick's authority, a retry on another endpoint names that
//! endpoint's, and a call's own authority still wins.

use crate::common;

use std::any::Any;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Instant;

use common::*;
use grpc_compio::client::__internal::FieldErrors;
use grpc_compio::client::__internal::WithRegistry;
use grpc_compio::client::__internal::{
    BuildContext, EndpointId, EndpointPicker, Hostname, LbConfig, LoadBalancer, Output, PickArgs,
    PickResult, Picked, PolicyBuilder, Registry, Update,
};
use grpc_compio::client::__internal::{ResolvedEndpoint, ResolverUpdate};
use grpc_compio::client::lb::{Policy, SubchannelState};
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Request, Response, Status};
use serde_json::{Map, Value};

#[derive(Clone, PartialEq, prost::Message)]
struct Text {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Text, Text>;

/// The authorities a backend saw, in order.
type Seen = Rc<RefCell<Vec<String>>>;

/// Answers with the authority the call named; fails UNAVAILABLE instead
/// when `fail` is set. Records every authority it sees.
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
                    return Err(Status::unavailable("try another"));
                }
                Ok(Response::new(Text { text: authority }))
            })
            .await
    }
}

// A policy that takes the endpoints in turn, one per pick, and names each
// pick's authority from the endpoint's `Hostname`, if it has one.

struct Rewriting;

#[derive(Debug)]
struct RewritingConfig;

impl PolicyBuilder for Rewriting {
    fn name(&self) -> &'static str {
        "rewriting"
    }

    fn parse_config(
        &self,
        _config: &Map<String, Value>,
        _path: &str,
        _registry: &Registry,
        _errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        Some(Rc::new(RewritingConfig))
    }
}

impl LbConfig for RewritingConfig {
    fn name(&self) -> &'static str {
        "rewriting"
    }

    fn build(&self, _ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(RewritingPolicy::default())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Default)]
struct RewritingPolicy {
    /// Each endpoint, in the resolver's order, with its hostname.
    endpoints: Vec<(EndpointId, Option<String>)>,
    ready: BTreeMap<EndpointId, bool>,
}

struct InTurn {
    endpoints: Vec<(EndpointId, Option<String>)>,
    next: Cell<usize>,
}

/// A request extension of the tests' own, which pickers record.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Tag(u32);

thread_local! {
    /// The [`Tag`] each pick on this thread saw, in order.
    static TAGS: RefCell<Vec<Option<Tag>>> = const { RefCell::new(Vec::new()) };
}

impl EndpointPicker for InTurn {
    fn pick(&self, call: &PickArgs<'_>) -> PickResult {
        let tag = call.extensions.get::<Tag>().copied();
        TAGS.with(|tags| tags.borrow_mut().push(tag));
        let i = self.next.get();
        self.next.set(i + 1);
        let (id, hostname) = &self.endpoints[i % self.endpoints.len()];
        let picked = Picked::new(*id);
        PickResult::Ready(match hostname {
            Some(h) => picked.with_authority(h.parse().unwrap()),
            None => picked,
        })
    }
}

impl LoadBalancer for RewritingPolicy {
    fn update(&mut self, update: Update, _now: Instant, out: &mut Output) -> Result<(), Status> {
        self.endpoints = update
            .endpoints?
            .iter()
            .map(|e| {
                (
                    e.id,
                    e.attributes.get::<Hostname>().map(|h| h.0.to_string()),
                )
            })
            .collect();
        for (id, _) in &self.endpoints {
            out.connect(*id);
        }
        out.publish_fixed(SubchannelState::Connecting);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        _now: Instant,
        out: &mut Output,
    ) {
        self.ready.insert(id, state.is_ready());
        if self
            .endpoints
            .iter()
            .all(|(id, _)| self.ready.get(id) == Some(&true))
        {
            let picker = InTurn {
                endpoints: self.endpoints.clone(),
                next: Cell::new(0),
            };
            out.publish(SubchannelState::Ready, Rc::new(picker));
        }
    }

    fn exit_idle(&mut self, _now: Instant, _out: &mut Output) {}
}

const RETRY: &str = r#"{"methodConfig": [{"name": [{"service": "test.Who"}],
        "retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.01s",
            "maxBackoff": "0.01s", "backoffMultiplier": 1,
            "retryableStatusCodes": ["UNAVAILABLE"]}}]}"#;

/// A channel over `endpoints` with the rewriting policy and retries.
fn channel(endpoints: Vec<ResolvedEndpoint>) -> Channel {
    channel_with(endpoints, Endpoint::from_static("http://backends:50051"))
}

/// As [`channel`], dialing with `template`.
fn channel_with(endpoints: Vec<ResolvedEndpoint>, template: Endpoint) -> Channel {
    let mut lb = Registry::default();
    lb.register(Rewriting);
    let update = ResolverUpdate::new(endpoints);
    let policy = Policy::from_json_with(&lb, r#"[{"rewriting": {}}]"#).unwrap();
    let template = template.service_config(RETRY.parse::<ServiceConfig>().unwrap());
    Channel::balance_with(
        template,
        WithRegistry::new(StaticResolver(Some(update)), lb),
        policy,
    )
}

/// A resolver that gives one update.
struct StaticResolver(Option<ResolverUpdate>);

impl grpc_compio::client::__internal::NameResolver for StaticResolver {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        match self.0.take() {
            Some(update) => Ok(update),
            None => std::future::pending().await,
        }
    }
}

fn named(addr: std::net::SocketAddr, hostname: Option<&str>) -> ResolvedEndpoint {
    let e = ResolvedEndpoint::new([addr]);
    match hostname {
        Some(h) => e.with_attribute(Hostname(Rc::from(h))),
        None => e,
    }
}

async fn call(client: &Client<Channel>, authority: Option<&str>) -> Result<String, Status> {
    let mut req = Request::new(Text::default());
    req.set_wait_for_ready(true);
    if let Some(a) = authority {
        req.set_authority(a.parse().unwrap());
    }
    let resp = client.unary(req, "/test.Who/Am", Codec::default()).await?;
    Ok(resp.into_inner().text)
}

#[test]
fn each_attempt_names_the_authority_of_its_pick() {
    rt::test(|| async {
        let (failing, answering) = (Seen::default(), Seen::default());
        let a = start(
            Who {
                seen: failing.clone(),
                fail: true,
            },
            Server::builder(),
        )
        .await;
        let b = start(
            Who {
                seen: answering.clone(),
                fail: false,
            },
            Server::builder(),
        )
        .await;
        let channel = channel(vec![
            named(a.addr, Some("a.example:443")),
            named(b.addr, Some("b.example")),
        ]);
        let client = Client::new(channel.clone());
        // The first attempt goes to `a`, which fails it; the retry goes to
        // `b` and names `b`'s hostname, not the first attempt's.
        assert_eq!(call(&client, None).await.unwrap(), "b.example");
        assert_eq!(*failing.borrow(), ["a.example:443"]);
        assert_eq!(*answering.borrow(), ["b.example"]);
        channel.close();
        a.shutdown().await;
        b.shutdown().await;
    });
}

/// Every attempt of a retried call sees the extensions its caller set: the
/// retry's pick sees the caller's [`Tag`], and the retry names the call's
/// own authority (kept in the extensions too).
#[test]
fn a_retry_sees_the_extensions_the_caller_set() {
    rt::test(|| async {
        let (failing, answering) = (Seen::default(), Seen::default());
        let a = start(
            Who {
                seen: failing.clone(),
                fail: true,
            },
            Server::builder(),
        )
        .await;
        let b = start(
            Who {
                seen: answering.clone(),
                fail: false,
            },
            Server::builder(),
        )
        .await;
        let channel = channel(vec![
            named(a.addr, Some("a.example")),
            named(b.addr, Some("b.example")),
        ]);
        let client = Client::new(channel.clone());
        TAGS.with(|tags| tags.borrow_mut().clear());
        let mut req = Request::new(Text::default());
        req.set_wait_for_ready(true);
        req.set_authority("mine.example".parse().unwrap());
        req.extensions_mut().insert(Tag(7));
        let resp = client.unary(req, "/test.Who/Am", Codec::default()).await;
        assert_eq!(resp.unwrap().into_inner().text, "mine.example");
        assert_eq!(*failing.borrow(), ["mine.example"], "the first attempt");
        assert_eq!(*answering.borrow(), ["mine.example"], "the retry");
        let tags = TAGS.with(|tags| tags.borrow().clone());
        assert_eq!(tags, [Some(Tag(7)), Some(Tag(7))], "both picks");
        channel.close();
        a.shutdown().await;
        b.shutdown().await;
    });
}

#[test]
fn a_call_authority_wins_over_the_pick() {
    rt::test(|| async {
        let seen = Seen::default();
        let s = start(
            Who {
                seen: seen.clone(),
                fail: false,
            },
            Server::builder(),
        )
        .await;
        let channel = channel(vec![named(s.addr, Some("picked.example"))]);
        let client = Client::new(channel.clone());
        assert_eq!(call(&client, None).await.unwrap(), "picked.example");
        assert_eq!(
            call(&client, Some("mine.example")).await.unwrap(),
            "mine.example"
        );
        channel.close();
        s.shutdown().await;
    });
}

#[test]
fn a_pick_without_an_authority_keeps_the_channel_default() {
    rt::test(|| async {
        let (failing, answering) = (Seen::default(), Seen::default());
        let a = start(
            Who {
                seen: failing.clone(),
                fail: true,
            },
            Server::builder(),
        )
        .await;
        let b = start(
            Who {
                seen: answering.clone(),
                fail: false,
            },
            Server::builder(),
        )
        .await;
        // The first pick rewrites; the retry's pick does not, and goes back
        // to the channel's own authority.
        let channel = channel(vec![named(a.addr, Some("a.example")), named(b.addr, None)]);
        let client = Client::new(channel.clone());
        assert_eq!(call(&client, None).await.unwrap(), "backends:50051");
        assert_eq!(*failing.borrow(), ["a.example"]);
        channel.close();
        a.shutdown().await;
        b.shutdown().await;
    });
}

/// Over TLS that checks host names, a pick may name only an authority the
/// server's certificate is valid for (gRFC A81's secure naming check);
/// TLS with a `server_name_check` of its own (xDS's SAN matchers) checks
/// no host names, so it lets any through.
#[cfg(feature = "tls")]
#[test]
fn over_tls_the_picked_authority_must_match_the_certificate() {
    use grpc_compio::Code;

    let pki = crate::certs::Pki::new();
    rt::test(|| {
        let (server_tls, client_tls) = (pki.server(), pki.client());
        async move {
            let seen = Seen::default();
            let who = Who {
                seen: seen.clone(),
                fail: false,
            };
            let s = start(who, Server::builder().tls_config(server_tls).unwrap()).await;
            let tls_channel = |hostname: &str, tls| {
                let template =
                    Endpoint::from_shared(format!("https://localhost:{}", s.addr.port()))
                        .unwrap()
                        .tls_config(tls)
                        .unwrap();
                channel_with(vec![named(s.addr, Some(hostname))], template)
            };
            // The certificate names 127.0.0.1: allowed.
            let channel = tls_channel("127.0.0.1:443", client_tls.clone());
            let client = Client::new(channel.clone());
            assert_eq!(call(&client, None).await.unwrap(), "127.0.0.1:443");
            channel.close();
            // It does not name this one: the call fails before it is sent.
            let channel = tls_channel("other.example", client_tls.clone());
            let client = Client::new(channel.clone());
            let err = call(&client, None).await.unwrap_err();
            assert_eq!(err.code(), Code::Unauthenticated, "{err:?}");
            assert!(err.message().contains("other.example"), "{err:?}");
            assert_eq!(*seen.borrow(), ["127.0.0.1:443"]);
            channel.close();
            // A server name check of its own checks no host names.
            let san_checked = client_tls.server_name_check(|_: &_| true);
            let channel = tls_channel("other.example", san_checked);
            let client = Client::new(channel.clone());
            assert_eq!(call(&client, None).await.unwrap(), "other.example");
            channel.close();
            s.shutdown().await;
        }
    });
}

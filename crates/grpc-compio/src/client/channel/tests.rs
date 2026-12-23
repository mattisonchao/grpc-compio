//! A call that fails before any of it was sent hands its request back
//! (`Channel::call_or_hand_back`), as it came, for `SlotAwareChannel` to
//! send on its ordinary connection instead.

use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::Unsent;
#[cfg(feature = "server")]
use crate::client::__internal::WithRegistry;
use crate::client::__internal::{NameResolver, ResolverUpdate};
use crate::client::config_selector::{
    CallConfig, ConfigSelector, FilterRequest, FilterStart, RouteFilter, RouteFilterCall,
};
use crate::client::lb::Policy;
use crate::client::{Channel, Endpoint};
use crate::credentials::{CallCredentials, CredentialsRequest};
use crate::metadata::{BinaryMetadataValue, MetadataMap};
use crate::request::CancellationHandle;
use crate::{Code, Request, Status, rt};

const PATH: &str = "/test.Hand/Back";

/// A request extension of the test's own.
#[derive(Clone, Debug, PartialEq)]
struct Tag(u32);

/// A request with what a hand-back must keep: several values of a key, a
/// binary value, its own user agent, an extension of its own and a
/// cancellation handle.
fn request() -> Request<()> {
    let mut request = Request::new(());
    let metadata = request.metadata_mut();
    metadata.append("x-many", "one".parse().unwrap());
    metadata.append("x-many", "two".parse().unwrap());
    metadata.insert("user-agent", "mine/1".parse().unwrap());
    metadata.insert_bin("x-raw-bin", BinaryMetadataValue::from_bytes(&[0, 1, 2]));
    request.extensions_mut().insert(Tag(7));
    let _ = request.cancellation_handle();
    request
}

/// Checks that `unsent` gave back a request as `expected` is: the same
/// metadata, the test's extension and a cancellation handle.
fn assert_as_it_came(unsent: &Unsent, expected: &Request<()>) {
    let request = unsent.request.as_ref().expect("the request comes back");
    assert_eq!(
        request.metadata().as_ref(),
        expected.metadata().as_ref(),
        "the metadata as it came"
    );
    assert_eq!(request.extensions().get::<Tag>(), Some(&Tag(7)));
    assert!(request.extensions().get::<CancellationHandle>().is_some());
}

/// An address nothing listens on.
async fn dead_addr() -> SocketAddr {
    // Not a port picked and freed: another process could take it, and the
    // "dead" address would answer (#188).
    rt::nothing_listens()
}

fn endpoint(addr: SocketAddr) -> Endpoint {
    Endpoint::from_shared(format!("http://{addr}")).unwrap()
}

async fn hand_back(channel: &Channel, path: &str, request: Request<()>) -> Unsent {
    match channel.call_or_hand_back(path, request, usize::MAX).await {
        Ok(_) => panic!("the call fails before it is sent"),
        Err(unsent) => unsent,
    }
}

#[test]
fn a_call_that_finds_no_connection_hands_its_request_back_as_it_came() {
    rt::test(|| async {
        let channel = Channel::from_endpoint(endpoint(dead_addr().await));
        let unsent = hand_back(&channel, PATH, request()).await;
        assert_eq!(unsent.status.code(), Code::Unavailable);
        assert!(!unsent.credentialed);
        assert_as_it_came(&unsent, &request());
        // A bad path fails before anything else, its request untouched.
        let unsent = hand_back(&channel, "no-slash", request()).await;
        assert_eq!(unsent.status.code(), Code::Unimplemented);
        assert_as_it_came(&unsent, &request());
        // So does a channel that was shut down.
        channel.shutdown();
        let unsent = hand_back(&channel, PATH, request()).await;
        assert_eq!(unsent.status.code(), Code::Cancelled);
        assert_as_it_came(&unsent, &request());
    });
}

/// A request without a cancellation handle comes back without one: the
/// channel adds none of its own (#185).
#[test]
fn a_request_without_a_cancellation_handle_comes_back_without_one() {
    rt::test(|| async {
        let channel = Channel::from_endpoint(endpoint(dead_addr().await));
        let mut request = Request::new(());
        request.metadata_mut().insert("x-one", "1".parse().unwrap());
        let unsent = hand_back(&channel, PATH, request).await;
        assert_eq!(unsent.status.code(), Code::Unavailable);
        let back = unsent.request.as_ref().expect("the request comes back");
        assert_eq!(back.metadata().get("x-one").unwrap(), "1");
        assert!(back.extensions().get::<CancellationHandle>().is_none());
    });
}

#[test]
fn a_lost_request_is_not_resent() {
    rt::test(|| async {
        let channel = Channel::from_endpoint(endpoint(dead_addr().await));
        let lost = Unsent::new(Status::unavailable("lost"), None);
        let status = channel.resend(PATH, lost, usize::MAX).await.unwrap_err();
        assert_eq!(
            (status.code(), status.message()),
            (Code::Unavailable, "lost")
        );
    });
}

/// Call credentials that count the calls they are asked for, and fail
/// with `Unavailable` while `fail` says so.
#[derive(Clone)]
struct Token {
    asked: Arc<AtomicUsize>,
    fail: bool,
}

impl CallCredentials for Token {
    async fn metadata(&self, _info: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
        self.asked.fetch_add(1, Ordering::Relaxed);
        if self.fail {
            return Err(Status::unavailable("the token server is down"));
        }
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", "Bearer t".parse().unwrap());
        Ok(metadata)
    }

    fn requires_transport_security(&self) -> bool {
        false
    }
}

#[test]
fn call_credentials_are_handed_back_with_the_request_and_never_applied_twice() {
    rt::test(|| async {
        let addr = dead_addr().await;
        let asked = Arc::new(AtomicUsize::new(0));
        let token = |fail| Token {
            asked: asked.clone(),
            fail,
        };
        // The second credentials fail: the request comes back without the
        // first's metadata, and the channel that resends it asks again.
        let failing = endpoint(addr)
            .call_credentials(token(false))
            .call_credentials(token(true));
        let channel = Channel::from_endpoint(failing);
        let unsent = hand_back(&channel, PATH, request()).await;
        assert_eq!(unsent.status.code(), Code::Unavailable);
        assert!(!unsent.credentialed);
        assert_as_it_came(&unsent, &request());
        assert_eq!(asked.load(Ordering::Relaxed), 2);
        let status = channel.resend(PATH, unsent, usize::MAX).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(asked.load(Ordering::Relaxed), 4, "asked again");

        // The credentials work and no connection does: the request comes
        // back with them, and a resend doesn't ask for them again.
        asked.store(0, Ordering::Relaxed);
        let channel = Channel::from_endpoint(endpoint(addr).call_credentials(token(false)));
        let unsent = hand_back(&channel, PATH, request()).await;
        assert_eq!(unsent.status.code(), Code::Unavailable);
        assert!(unsent.credentialed);
        let mut expected = request();
        expected
            .metadata_mut()
            .insert("authorization", "Bearer t".parse().unwrap());
        assert_as_it_came(&unsent, &expected);
        let status = channel.resend(PATH, unsent, usize::MAX).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(asked.load(Ordering::Relaxed), 1, "asked once");
    });
}

/// A resolver that gives `update`, if any, then nothing more.
struct Once(Option<ResolverUpdate>);

impl NameResolver for Once {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        match self.0.take() {
            Some(update) => Ok(update),
            None => std::future::pending().await,
        }
    }
}

#[test]
fn a_call_that_times_out_waiting_for_its_resolver_hands_its_request_back() {
    rt::test(|| async {
        let template = Endpoint::from_static("http://nowhere:50051");
        let channel = Channel::balance_with(template, Once(None), Policy::default());
        let timed = || {
            let mut request = request();
            request.set_timeout(Duration::from_millis(20));
            request
        };
        let unsent = hand_back(&channel, PATH, timed()).await;
        assert_eq!(unsent.status.code(), Code::DeadlineExceeded);
        assert_as_it_came(&unsent, &timed());
    });
}

/// Configures each call with an extension, a request hash and a filter
/// that adds metadata (the config adds to the request), failing where the
/// test asks.
struct Configured {
    fail_select: bool,
    fail_filter: bool,
}

impl ConfigSelector for Configured {
    fn select(&self, _path: &str, _md: &MetadataMap) -> Result<CallConfig, Status> {
        if self.fail_select {
            return Err(Status::unavailable("no config"));
        }
        let mut config = CallConfig::default();
        config.extensions.insert(Tag(99));
        config.request_hash = Some(1);
        config.filters.push(Rc::new(Marking(self.fail_filter)));
        Ok(config)
    }
}

/// Adds `x-filtered` to each call; with `true`, then fails it.
struct Marking(bool);

impl RouteFilter for Marking {
    fn new_call(&self, _path: &str) -> Box<dyn RouteFilterCall> {
        Box::new(Marking(self.0))
    }
}

impl RouteFilterCall for Marking {
    fn start(&mut self, request: &mut FilterRequest<'_>) -> FilterStart {
        request
            .metadata
            .insert("x-filtered", "yes".parse().unwrap());
        match self.0 {
            true => FilterStart::fail(Status::unavailable("filtered out")),
            false => FilterStart::proceed(),
        }
    }
}

#[test]
fn what_the_call_config_adds_is_not_in_the_request_handed_back() {
    rt::test(|| async {
        let addr = dead_addr().await;
        for (fail_select, fail_filter) in [(true, false), (false, true), (false, false)] {
            let channel = Channel::from_endpoint(endpoint(addr));
            channel.set_config_selector(Configured {
                fail_select,
                fail_filter,
            });
            let unsent = hand_back(&channel, PATH, request()).await;
            assert_eq!(unsent.status.code(), Code::Unavailable);
            // Without the filter's metadata, and with the request's own
            // extension, not the config's.
            assert_as_it_came(&unsent, &request());
        }
    });
}

#[cfg(feature = "server")]
mod served {
    use super::*;

    use crate::client::__internal::FieldErrors;
    use crate::client::__internal::ResolvedEndpoint;
    use crate::client::__internal::{
        BuildContext, EndpointId, EndpointPicker, LbConfig, LoadBalancer, Output, PickArgs,
        PickResult, Picked, PolicyBuilder, Registry, Update,
    };
    use crate::client::lb::{Policy, SubchannelState};
    use crate::server::{Call, Listener, ListenerOptions, Server, Service};

    /// Answers nothing: no call reaches it.
    struct Nothing;

    impl Service for Nothing {
        async fn call(&self, _call: Call) -> Status {
            Status::unimplemented("nothing")
        }
    }

    /// A server whose request header limit no call fits in. Keeps serving
    /// until the test ends.
    async fn strict_server() -> SocketAddr {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let mut server = Server::builder().http2_max_header_list_size(64);
        let router = server.add_service_named("test.Hand", Nothing);
        let serving = router.listener(listener).serve();
        rt::spawn(serving).detach();
        addr
    }

    /// Calls until a call fails before it is sent: once the client knows
    /// the server's header limit, every call does.
    async fn refused(channel: &Channel, request: impl Fn() -> Request<()>) -> Unsent {
        rt::timeout(Duration::from_secs(10), async {
            loop {
                if let Err(unsent) = channel.call_or_hand_back(PATH, request(), usize::MAX).await {
                    return unsent;
                }
                rt::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a call fails before it is sent")
    }

    #[test]
    fn a_call_whose_head_the_server_would_refuse_hands_its_metadata_back() {
        rt::test(|| async {
            let channel = Channel::from_endpoint(endpoint(strict_server().await));
            channel.ready().await.unwrap();
            // The head had our user agent after the call's, and headers of
            // its own; none of them comes back.
            let unsent = refused(&channel, request).await;
            assert_ne!(unsent.status.code(), Code::Ok);
            assert_as_it_came(&unsent, &request());
            // A call without a user agent of its own gets none back.
            let bare = || {
                let mut request = request();
                request.metadata_mut().remove("user-agent");
                request
            };
            let unsent = refused(&channel, bare).await;
            assert_as_it_came(&unsent, &bare());
        });
    }

    /// A policy whose picks add `x-pick-data` to the call's metadata.
    struct Tagging;

    #[derive(Debug)]
    struct TaggingConfig;

    impl PolicyBuilder for Tagging {
        fn name(&self) -> &'static str {
            "tagging"
        }

        fn parse_config(
            &self,
            _config: &serde_json::Map<String, serde_json::Value>,
            _path: &str,
            _registry: &Registry,
            _errors: &mut FieldErrors,
        ) -> Option<Rc<dyn LbConfig>> {
            Some(Rc::new(TaggingConfig))
        }
    }

    impl LbConfig for TaggingConfig {
        fn name(&self) -> &'static str {
            "tagging"
        }

        fn build(&self, _ctx: &BuildContext) -> Box<dyn LoadBalancer> {
            Box::new(TaggingPolicy(None))
        }

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    struct TaggingPolicy(Option<EndpointId>);

    struct TagPicker(EndpointId);

    impl EndpointPicker for TagPicker {
        fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
            let mut metadata = MetadataMap::new();
            metadata.insert("x-many", "picked".parse().unwrap());
            PickResult::Ready(Picked::new(self.0).with_metadata(metadata))
        }
    }

    impl LoadBalancer for TaggingPolicy {
        fn update(
            &mut self,
            update: Update,
            _now: std::time::Instant,
            out: &mut Output,
        ) -> Result<(), Status> {
            self.0 = update.endpoints?.first().map(|e| e.id);
            if let Some(id) = self.0 {
                out.connect(id);
            }
            out.publish_fixed(SubchannelState::Connecting);
            Ok(())
        }

        fn endpoint_state(
            &mut self,
            id: EndpointId,
            state: &SubchannelState,
            _now: std::time::Instant,
            out: &mut Output,
        ) {
            if Some(id) == self.0 && state.is_ready() {
                out.publish(SubchannelState::Ready, Rc::new(TagPicker(id)));
            }
        }

        fn exit_idle(&mut self, _now: std::time::Instant, _out: &mut Output) {}
    }

    #[test]
    fn metadata_a_pick_adds_is_not_in_the_metadata_handed_back() {
        rt::test(|| async {
            let addr = strict_server().await;
            let mut registry = Registry::default();
            registry.register(Tagging);
            let policy = Policy::from_json_with(&registry, r#"[{"tagging": {}}]"#).unwrap();
            let update = ResolverUpdate::new([ResolvedEndpoint::new([addr])]);
            let template = Endpoint::from_static("http://strict:50051");
            let channel = Channel::balance_with(
                template,
                WithRegistry::new(Once(Some(update)), registry),
                policy,
            );
            channel.ready().await.unwrap();
            // The pick replaced the call's `x-many`; the call's come back.
            let unsent = refused(&channel, request).await;
            assert_as_it_came(&unsent, &request());
        });
    }
}

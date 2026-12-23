//! The client's builders and plain values: endpoint conversions and
//! settings as their `Debug` shows them, resolver updates, the DNS
//! resolver's schedule, connectors, and slot-aware channels that can't
//! steer.

use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use crate::common::manual::ManualResolver;
use bytes::Bytes;
use grpc_compio::client::__internal::{CallConfig, ConfigSelector};
use grpc_compio::client::__internal::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::client::lb::Policy;
use grpc_compio::client::resolver::{DnsResolver, StaticResolver};
use grpc_compio::client::{
    Channel, ConnectTarget, Endpoint, GrpcService, SlotAwareChannel, TcpConnector,
};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::metrics::{MetricDescriptor, MetricsRecorder};
use grpc_compio::routing::{Route, RouteKey, RouteRequest};
use grpc_compio::server::{Call, Server};
use grpc_compio::{Code, Request, Status, rt};

use crate::common::script::{path, script};
use crate::common::{Refusing, Running, start};

/// An endpoint converts from a static string, a `String` and a `Uri`; a
/// `unix` URI is read as a socket path, and a URI without a host is refused.
#[test]
fn endpoints_convert_from_strings_and_uris() {
    let from_static = Endpoint::try_from("http://10.0.0.1:1").unwrap();
    assert_eq!(from_static.uri(), "http://10.0.0.1:1/");
    let from_string = Endpoint::try_from(String::from("http://10.0.0.2:2")).unwrap();
    assert_eq!(from_string.uri(), "http://10.0.0.2:2/");
    let from_uri = Endpoint::try_from(http::Uri::from_static("http://10.0.0.3:3")).unwrap();
    assert_eq!(from_uri.uri(), "http://10.0.0.3:3/");

    // Read as `Endpoint::from_shared` reads a `unix:` string, which takes
    // no host.
    let unix =
        Endpoint::try_from(http::Uri::from_static("unix://localhost/tmp/a.sock")).unwrap_err();
    assert_eq!(
        unix.to_string(),
        "invalid endpoint: unix://localhost/tmp/a.sock: unix:// takes an absolute path"
    );

    let hostless = Endpoint::try_from(http::Uri::from_static("/just/a/path")).unwrap_err();
    assert_eq!(
        hostless.to_string(),
        "invalid endpoint: /just/a/path: no host"
    );
}

/// Discards every metric.
struct Discard;

impl MetricsRecorder for Discard {
    fn add_counter(&self, _: &MetricDescriptor, _: u64, _: &[&str], _: &[&str]) {}
    fn record_histogram(&self, _: &MetricDescriptor, _: f64, _: &[&str], _: &[&str]) {}
    fn record_gauge(&self, _: &MetricDescriptor, _: i64, _: &[&str], _: &[&str]) {}
}

/// Window sizes, a metrics recorder, connectors, and a multiplier that
/// isn't finite, as the endpoint's `Debug` shows them.
#[test]
fn endpoint_settings_show_in_its_debug() {
    let endpoint = Endpoint::from_static("http://10.0.0.1:1")
        .initial_stream_window_size(Some(1 << 20))
        .initial_connection_window_size(Some(1 << 22))
        .metrics_recorder(Arc::new(Discard))
        .connect_backoff(Duration::from_millis(10), f64::NAN, Duration::from_secs(1));
    let debug = format!("{endpoint:?}");
    for want in [
        "stream_window: 1048576",
        "connection_window: 4194304",
        "MetricsRecorder",
        "multiplier: 1.0",
    ] {
        assert!(debug.contains(want), "{want}: {debug}");
    }

    let local = Endpoint::from_static("http://10.0.0.1:1").connector(TcpConnector::new());
    assert!(
        format!("{local:?}").contains("Connector(local "),
        "{local:?}"
    );
    let per_slot = Endpoint::from_static("http://10.0.0.1:1").connector_with(TcpConnector::new);
    assert!(
        format!("{per_slot:?}").contains("Connector(per slot)"),
        "{per_slot:?}"
    );
}

/// A user agent goes before grpc-compio's own; one a header can't carry
/// is refused.
#[test]
fn user_agents() {
    let endpoint = Endpoint::from_static("http://10.0.0.1:1")
        .user_agent("my-app/1")
        .unwrap();
    assert!(
        format!("{endpoint:?}").contains("\"my-app/1 grpc-compio/"),
        "{endpoint:?}"
    );
    let bad = Endpoint::from_static("http://10.0.0.1:1")
        .user_agent("bad\nagent")
        .unwrap_err();
    assert!(bad.to_string().starts_with("invalid endpoint: "), "{bad}");
}

/// A balanced channel being built shows its policy.
#[test]
fn a_balanced_builder_shows_its_policy() {
    let builder = Channel::balanced(
        Endpoint::from_static("http://10.0.0.1:1"),
        StaticResolver::new([]),
    )
    .policy(Policy::RoundRobin);
    let debug = format!("{builder:?}");
    assert!(
        debug.starts_with("Balanced { policy: RoundRobin"),
        "{debug}"
    );
}

struct NoConfig;

impl ConfigSelector for NoConfig {
    fn select(&self, _path: &str, _md: &MetadataMap) -> Result<CallConfig, Status> {
        Ok(CallConfig::default())
    }
}

/// A resolver update and its endpoints keep what they are given, and
/// show it.
#[test]
fn resolver_updates_keep_what_they_are_given() {
    let addr = "10.0.0.1:1".parse().unwrap();
    let endpoint = ResolvedEndpoint::new([addr])
        .with_weight(7)
        .with_hash_key("key-1");
    assert_eq!(endpoint.weight, 7);
    assert_eq!(endpoint.hash_key.as_deref(), Some("key-1"));
    let update = ResolverUpdate::new([endpoint])
        .with_service_config("{}")
        .with_config_selector(Rc::new(NoConfig));
    assert!(update.config_selector.is_some());
    let debug = format!("{update:?}");
    assert!(
        debug.starts_with("ResolverUpdate { endpoints: ["),
        "{debug}"
    );
    assert!(debug.contains("weight: 7"), "{debug}");
    assert!(debug.contains("config_selector: true"), "{debug}");
}

/// A manual resolver shows what it holds for the channel.
#[test]
fn a_manual_resolver_shows_its_pending_result() {
    let resolver = ManualResolver::new();
    resolver.fail("no such host");
    assert_eq!(
        format!("{resolver:?}"),
        r#"ManualResolver { pending: Some(Err("no such host")), resolve_now: 0 }"#
    );
}

/// The DNS resolver looks up at once until its first lookup, whatever it
/// is asked; after one, a request to look again waits for the minimum
/// time between lookups, and an earlier refresh stays.
#[test]
fn dns_resolve_now_keeps_the_earliest_lookup() {
    rt::test(|| async {
        let mut resolver = DnsResolver::new("localhost", 1)
            .refresh_interval(Duration::from_millis(100))
            .min_time_between_resolutions(Duration::from_secs(3600));
        resolver.resolve_now();
        assert!(format!("{resolver:?}").contains("due: Now"), "{resolver:?}");
        resolver.next().await.unwrap();
        let start = rt::now();
        // The refresh 100 ms on is earlier than the minimum: it stays.
        resolver.resolve_now();
        assert!(format!("{resolver:?}").contains("due: At("), "{resolver:?}");
        resolver.next().await.unwrap();
        let waited = rt::now() - start;
        assert!(
            waited >= Duration::from_millis(90) && waited < Duration::from_secs(60),
            "{waited:?}"
        );
    });
}

/// A server whose `Hint` method names slot 2 as the owner of its key.
async fn hinting() -> Running {
    let service = script(|mut call: Call| async move {
        let _ = call.requests.message().await;
        let mut metadata = MetadataMap::new();
        metadata.insert("compio-owner-slot", "2".parse().unwrap());
        call.responses.set_metadata(metadata);
        call.responses.send_headers();
        let _ = call.responses.send_message(Bytes::from_static(b"ok")).await;
        Status::new(Code::Ok, "")
    });
    start(service, Server::builder()).await
}

/// Every call has key 1.
fn key_one(_req: &RouteRequest<'_>) -> Route {
    Route::Key(RouteKey::from(1u64))
}

async fn hint_call(channel: &SlotAwareChannel) {
    let stream = channel
        .call(&path("Hint"), Request::new(()), 1024)
        .await
        .unwrap();
    stream.send_message(Bytes::from_static(b"x")).await.unwrap();
    stream.close_send();
    while stream.message().await.unwrap().is_some() {}
}

/// A slot-aware channel whose endpoint dials with a connector learns hints
/// but never steers: hinted calls go on its one connection, dialed by the
/// connector (which sees the endpoint's URI). It shows its settings, and
/// shutting it down twice is harmless.
#[test]
fn a_slot_aware_channel_over_a_connector_never_steers() {
    rt::test(|| async {
        let server = hinting().await;
        let uri = format!("http://{}/", server.addr);
        let dials = Rc::new(std::cell::Cell::new(0));
        let connector = {
            let dials = dials.clone();
            let uri = uri.clone();
            move |target: ConnectTarget| {
                let dials = dials.clone();
                let uri = uri.clone();
                async move {
                    dials.set(dials.get() + 1);
                    assert_eq!(target.uri().to_string(), uri);
                    TcpConnector::new()
                        .tcp_nodelay(true)
                        .tcp_keepalive(Duration::from_secs(60))
                        .tcp_keepalive_interval(Duration::from_secs(10))
                        .tcp_keepalive_retries(3)
                        .dial(&target)
                        .await
                }
            }
        };
        let endpoint = Endpoint::from_shared(uri).unwrap().connector(connector);
        let channel = SlotAwareChannel::new(endpoint)
            .route_by(key_one)
            .hint_memory(8 * 128);
        hint_call(&channel).await;
        assert!(channel.cached_slot(RouteKey::from(1u64)).is_some());
        // Hinted now, and still on the one connection.
        hint_call(&channel).await;
        assert_eq!(dials.get(), 1);
        let debug = format!("{channel:?}");
        assert!(debug.starts_with("SlotAwareChannel { uri: "), "{debug}");
        assert!(debug.contains("hint_memory: 1024"), "{debug}");
        assert!(debug.contains("steered_slots: 0"), "{debug}");
        channel.shutdown();
        channel.shutdown();
        server.shutdown().await;
    });
}

/// The TCP connector resolves a host name, dials listed addresses as they
/// are, and says which address refused it.
#[test]
fn the_tcp_connector_resolves_names_and_reports_refusals() {
    rt::test(|| async {
        let server = hinting().await;
        let connector = TcpConnector::new();
        let by_name = Endpoint::from_shared(format!("http://localhost:{}", server.addr.port()))
            .unwrap()
            .connector(connector);
        let channel = by_name.connect_lazy();
        hint_call_on(&channel).await;
        channel.shutdown();

        let refusing = Refusing::new("10.0.9.3");
        let error = connector.dial_any(&[refusing.addr]).await.unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with(&format!("dial tcp {}: ", refusing.addr)),
            "{error}"
        );
        let listed = Endpoint::from_static("http://unused.invalid:1").connector(
            move |target: ConnectTarget| async move {
                assert!(!target.addresses().is_empty());
                TcpConnector::new().dial(&target).await
            },
        );
        let channel = Channel::balance_with(
            listed,
            StaticResolver::new([server.addr]),
            Policy::PickFirst,
        );
        hint_call_on(&channel).await;
        channel.shutdown();
        server.shutdown().await;
    });
}

async fn hint_call_on(channel: &Channel) {
    let stream = channel
        .call(&path("Hint"), Request::new(()), 1024)
        .await
        .unwrap();
    stream.send_message(Bytes::from_static(b"x")).await.unwrap();
    stream.close_send();
    while stream.message().await.unwrap().is_some() {}
}

/// A channel shows where it goes: its one endpoint, its endpoints, or its
/// resolver's template; shutting it down twice is harmless.
#[test]
fn channels_show_where_they_go() {
    let one = Channel::from_endpoint(Endpoint::from_static("http://10.0.0.1:1"));
    assert_eq!(
        format!("{one:?}"),
        r#"Channel { uri: http://10.0.0.1:1/, policy: PickFirst, connected: false }"#
    );
    one.shutdown();
    one.shutdown();
    let list = Channel::balance_list([
        Endpoint::from_static("http://10.0.0.1:1"),
        Endpoint::from_static("http://10.0.0.2:2"),
    ]);
    assert!(
        format!("{list:?}")
            .starts_with("Channel { endpoints: [http://10.0.0.1:1/, http://10.0.0.2:2/]"),
        "{list:?}"
    );
    let resolved = Channel::balance_with(
        Endpoint::from_static("http://10.0.0.3:3"),
        StaticResolver::new([]),
        Policy::RoundRobin,
    );
    assert!(
        format!("{resolved:?}").starts_with("Channel { template: http://10.0.0.3:3/"),
        "{resolved:?}"
    );
}

/// Window sizes of `None` keep the defaults.
#[test]
fn unset_window_sizes_keep_the_defaults() {
    let default = format!("{:?}", Endpoint::from_static("http://10.0.0.1:1"));
    let unset = Endpoint::from_static("http://10.0.0.1:1")
        .initial_stream_window_size(None)
        .initial_connection_window_size(None);
    assert_eq!(format!("{unset:?}"), default);
}

/// An endpoint named by host name is looked up when dialed; one whose name
/// doesn't resolve fails its calls UNAVAILABLE, saying so.
#[test]
fn endpoints_by_host_name() {
    rt::test(|| async {
        let server = hinting().await;
        let by_name = Endpoint::from_shared(format!("http://localhost:{}", server.addr.port()))
            .unwrap()
            .connect_lazy();
        hint_call_on(&by_name).await;
        by_name.shutdown();
        server.shutdown().await;

        let nowhere = Endpoint::from_static("http://no-such-host.invalid:1").connect_lazy();
        let status = match nowhere.call(&path("Hint"), Request::new(()), 1024).await {
            Ok(_) => panic!("opened a call to nowhere"),
            Err(status) => status,
        };
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        assert!(
            status
                .message()
                .contains("resolve http://no-such-host.invalid:1/: "),
            "{status:?}"
        );
        nowhere.shutdown();
    });
}

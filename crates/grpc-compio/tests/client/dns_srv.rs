//! The built-in DNS resolver's grpclb SRV lookups (gRFC A5), end to end: a
//! channel to `dns://<fake DNS server>/svc` hands the policy the balancers as a
//! `GrpclbBalancers` attribute when SRV queries are on, and addresses only when
//! they are off, fail or find nothing.

use std::any::Any;
use std::cell::RefCell;
use std::net::{Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::time::{Duration, Instant};

use crate::dns::FakeDns;
use grpc_compio::client::__internal::FieldErrors;
use grpc_compio::client::__internal::{
    BuildContext, EndpointId, GrpclbBalancer, GrpclbBalancers, LbConfig, LoadBalancer, Output,
    PolicyBuilder, Registry, Update,
};
use grpc_compio::client::lb::{Policy, SubchannelState};
use grpc_compio::client::resolver::ResolverRegistry;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::rt;
use hickory_proto::op::ResponseCode;
use hickory_proto::rr::RecordType;
use serde_json::{Map, Value};

/// What the policy saw in each update: the endpoints' addresses, and the
/// grpclb balancers if the update had them.
type Seen = Rc<RefCell<Vec<(Vec<SocketAddr>, Option<GrpclbBalancers>)>>>;

/// A policy that records its updates and connects to nothing.
struct Recorder(Seen);

#[derive(Debug)]
struct RecorderConfig(Seen);

impl PolicyBuilder for Recorder {
    fn name(&self) -> &'static str {
        "srv_recorder"
    }

    fn parse_config(
        &self,
        _config: &Map<String, Value>,
        _path: &str,
        _registry: &Registry,
        _errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        Some(Rc::new(RecorderConfig(self.0.clone())))
    }
}

impl LbConfig for RecorderConfig {
    fn name(&self) -> &'static str {
        "srv_recorder"
    }

    fn build(&self, _ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(RecorderPolicy(self.0.clone()))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct RecorderPolicy(Seen);

impl LoadBalancer for RecorderPolicy {
    fn update(
        &mut self,
        update: Update,
        _now: Instant,
        out: &mut Output,
    ) -> Result<(), grpc_compio::Status> {
        let addresses = match &update.endpoints {
            Ok(endpoints) => endpoints
                .iter()
                .flat_map(|e| e.addresses.iter().copied())
                .collect(),
            Err(_) => Vec::new(),
        };
        let balancers = update.attributes.get::<GrpclbBalancers>().cloned();
        self.0.borrow_mut().push((addresses, balancers));
        out.publish_fixed(SubchannelState::Connecting);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        _id: EndpointId,
        _state: &SubchannelState,
        _now: Instant,
        _out: &mut Output,
    ) {
    }

    fn exit_idle(&mut self, _now: Instant, _out: &mut Output) {}
}

/// A channel to `target` with the recording policy, SRV queries as asked;
/// the first update its policy got.
async fn first_update(
    target: &str,
    srv: Option<bool>,
) -> (Vec<SocketAddr>, Option<GrpclbBalancers>) {
    let seen = Seen::default();
    let mut registry = Registry::default();
    registry.register(Recorder(seen.clone()));
    let policy = Policy::from_json_with(&registry, r#"[{"srv_recorder": {}}]"#).unwrap();
    let channel = Channel::from_target_with(
        target,
        &ResolverRegistry::new(),
        policy,
        |endpoint: Endpoint| match srv {
            Some(enabled) => endpoint.dns_srv_queries(enabled),
            None => endpoint,
        },
    )
    .unwrap();
    channel.state(true);
    let start = rt::now();
    loop {
        if let Some(first) = seen.borrow().first() {
            return first.clone();
        }
        assert!(rt::now() - start < Duration::from_secs(60), "no update");
        rt::sleep(Duration::from_millis(10)).await;
    }
}

const PORT: u16 = 50051;

fn at(ip: [u8; 4], port: u16) -> SocketAddr {
    SocketAddr::new(Ipv4Addr::from(ip).into(), port)
}

/// `svc.test` at 10.0.0.1, with two balancers named by SRV, the first with
/// the lower priority: DNS order is kept (A5 ignores priority and weight).
async fn dns_with_balancers() -> FakeDns {
    let dns = FakeDns::start().await;
    dns.ip("svc.test", Ipv4Addr::new(10, 0, 0, 1))
        .srv_weighted("_grpclb._tcp.svc.test", 10, 0, "lb-b.test", 1234)
        .srv_weighted("_grpclb._tcp.svc.test", 0, 100, "lb-a.test", 1235)
        .ip("lb-b.test", Ipv4Addr::new(10, 0, 1, 2))
        .ip("lb-a.test", Ipv4Addr::new(10, 0, 1, 1))
        .ip("lb-a.test", Ipv4Addr::new(10, 0, 1, 3));
    dns
}

#[test]
fn srv_queries_hand_the_balancers_to_the_policy() {
    rt::test(|| async {
        let dns = dns_with_balancers().await;
        let target = format!("dns://{}/svc.test:{PORT}", dns.addr());
        let (addresses, balancers) = first_update(&target, Some(true)).await;
        assert_eq!(addresses, [at([10, 0, 0, 1], PORT)]);
        assert_eq!(
            balancers.expect("the balancers").balancers,
            [
                GrpclbBalancer::new(at([10, 0, 1, 2], 1234), "lb-b.test"),
                GrpclbBalancer::new(at([10, 0, 1, 1], 1235), "lb-a.test"),
                GrpclbBalancer::new(at([10, 0, 1, 3], 1235), "lb-a.test"),
            ]
        );
    });
}

#[test]
fn srv_queries_are_off_by_default() {
    rt::test(|| async {
        let dns = dns_with_balancers().await;
        let target = format!("dns://{}/svc.test:{PORT}", dns.addr());
        for srv in [None, Some(false)] {
            let (addresses, balancers) = first_update(&target, srv).await;
            assert_eq!(addresses, [at([10, 0, 0, 1], PORT)]);
            assert!(balancers.is_none());
        }
        let asked_srv = dns
            .queries()
            .iter()
            .any(|(_, kind, _)| *kind == RecordType::SRV);
        assert!(!asked_srv, "{:?}", dns.queries());
    });
}

#[test]
fn a_failed_or_empty_srv_lookup_gives_addresses_only() {
    rt::test(|| async {
        let dns = FakeDns::start().await;
        dns.ip("plain.test", Ipv4Addr::new(10, 0, 0, 1))
            .ip("broken.test", Ipv4Addr::new(10, 0, 0, 2))
            .fail("_grpclb._tcp.broken.test", ResponseCode::ServFail)
            .ip("nameless.test", Ipv4Addr::new(10, 0, 0, 3))
            .srv("_grpclb._tcp.nameless.test", "nowhere.test", 1234);
        for (host, ip) in [
            ("plain.test", [10, 0, 0, 1]),
            ("broken.test", [10, 0, 0, 2]),
            ("nameless.test", [10, 0, 0, 3]),
        ] {
            let target = format!("dns://{}/{host}:{PORT}", dns.addr());
            let (addresses, balancers) = first_update(&target, Some(true)).await;
            assert_eq!(addresses, [at(ip, PORT)], "{host}");
            assert!(balancers.is_none(), "{host}");
        }
    });
}

#[test]
fn balancers_without_addresses_still_make_an_update() {
    rt::test(|| async {
        let dns = FakeDns::start().await;
        dns.srv("_grpclb._tcp.lb-only.test", "lb.test", 1234)
            .ip("lb.test", Ipv4Addr::new(10, 0, 1, 1));
        let target = format!("dns://{}/lb-only.test:{PORT}", dns.addr());
        let (addresses, balancers) = first_update(&target, Some(true)).await;
        assert!(addresses.is_empty());
        assert_eq!(
            balancers.expect("the balancers").balancers,
            [GrpclbBalancer::new(at([10, 0, 1, 1], 1234), "lb.test")]
        );
    });
}

#[test]
fn ip_addresses_and_localhost_skip_srv() {
    rt::test(|| async {
        let dns = FakeDns::start().await;
        dns.ip("localhost", Ipv4Addr::LOCALHOST);
        for host in ["127.0.0.1", "[::1]", "localhost"] {
            let target = format!("dns://{}/{host}:{PORT}", dns.addr());
            let (addresses, balancers) = first_update(&target, Some(true)).await;
            assert!(!addresses.is_empty(), "{host}");
            assert!(balancers.is_none(), "{host}");
        }
        let asked_srv = dns
            .queries()
            .iter()
            .any(|(_, kind, _)| *kind == RecordType::SRV);
        assert!(!asked_srv, "{:?}", dns.queries());
    });
}

#[test]
fn srv_queries_without_a_dns_server_use_the_system_config() {
    rt::test(|| async {
        // No `dns://<server>/` authority: the SRV query takes the system's
        // DNS config. A label longer than 63 bytes is no DNS name, so neither
        // the SRV query nor the address lookup leaves the host: this test
        // never asks the host's DNS servers anything.
        let host = format!("{}.test", "a".repeat(64));
        let (addresses, balancers) =
            first_update(&format!("dns:///{host}:{PORT}"), Some(true)).await;
        assert!(addresses.is_empty(), "{addresses:?}");
        assert!(balancers.is_none());
    });
}

//! The `grpclb` policy (gRFC A26): the resolver names the balancers (gRFC
//! A5's SRV records, as a [`GrpclbBalancers`] attribute), the policy asks
//! them for a server list on a balancer call, and spreads calls over the
//! list's backends with a child policy (round_robin or pick_first), with
//! the list's drops and tokens. Until a list comes, and while the balancers
//! can't give one, it falls back to the resolver's backends.
//!
//! The backends are endpoints of the policy's own
//! ([`Output::own_endpoints`]): the channel makes their subchannels and
//! names them in the next update ([`OwnEndpoints`]). A backend that leaves
//! the list stays asked for the subchannel cache interval, so it is still
//! connected if it comes back.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::rc::Rc;
use std::time::{Duration, Instant};

use grpc_compio::client::__internal::FieldErrors;
use grpc_compio::client::__internal::ResolvedEndpoint;
use grpc_compio::client::__internal::{
    BuildContext, EndpointId, EndpointState, GracefulSwitch, GrpclbBalancer, GrpclbBalancers,
    LbConfig, LoadBalancer, Output, OwnEndpoints, PickerUpdate, PolicyBuilder, Registry, Update,
    config_of,
};
use grpc_compio::client::lb::{LoadReport, Policy, SubchannelState};
use grpc_compio::client::resolver::StaticResolver;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::{Status, rt};
use serde_json::{Map, Value};

use crate::balancer::{self, Event, Inbox};
use crate::config::{self, Parsed};
use crate::pb::Server;
use crate::picker::{Entry, GrpclbPicker, ServerList};
use crate::stats::Stats;

/// The policy's name in `loadBalancingConfig`.
pub const NAME: &str = "grpclb";

/// How long the policy waits for a first server list before it uses the
/// resolver's backends, as gRPC C++'s `GRPC_ARG_GRPCLB_FALLBACK_TIMEOUT_MS`.
pub const DEFAULT_FALLBACK_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a backend that left the server list keeps its subchannel, as
/// gRPC C++'s `GRPC_ARG_GRPCLB_SUBCHANNEL_CACHE_INTERVAL_MS`.
pub const DEFAULT_SUBCHANNEL_CACHE_INTERVAL: Duration = Duration::from_secs(10);

type MakeEndpoint = Rc<dyn Fn(&GrpclbBalancer) -> Endpoint>;

/// The `grpclb` policy, for a channel to `service_name`, the name it asks
/// the balancers about unless the config's `serviceName` says otherwise.
/// Register it in the channel's [`Registry`], and select it with a service
/// config such as `{"loadBalancingConfig": [{"grpclb": {"childPolicy":
/// [{"round_robin": {}}]}}]}`. The balancers come from the resolver: turn
/// on SRV queries in the DNS resolver
/// ([`Endpoint::dns_srv_queries`](grpc_compio::client::Endpoint)), or give
/// a [`GrpclbBalancers`] attribute from your own.
///
/// ```
/// use grpc_compio::client::__internal::Registry;
/// use grpc_compio_grpclb::GrpclbPolicy;
///
/// let mut registry = Registry::default();
/// registry.register(GrpclbPolicy::new("my-service.example.com"));
/// ```
#[derive(Clone)]
pub struct GrpclbPolicy {
    service_name: Rc<str>,
    fallback_timeout: Duration,
    call_timeout: Option<Duration>,
    subchannel_cache_interval: Duration,
    balancer_endpoint: Option<MakeEndpoint>,
}

impl fmt::Debug for GrpclbPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrpclbPolicy")
            .field("service_name", &self.service_name)
            .field("fallback_timeout", &self.fallback_timeout)
            .field("call_timeout", &self.call_timeout)
            .field("subchannel_cache_interval", &self.subchannel_cache_interval)
            .field("balancer_endpoint", &self.balancer_endpoint.is_some())
            .finish()
    }
}

impl GrpclbPolicy {
    /// The policy of a channel to `service_name` (the target's host, as
    /// gRPC C++ names the service).
    pub fn new(service_name: impl Into<Rc<str>>) -> Self {
        GrpclbPolicy {
            service_name: service_name.into(),
            fallback_timeout: DEFAULT_FALLBACK_TIMEOUT,
            call_timeout: None,
            subchannel_cache_interval: DEFAULT_SUBCHANNEL_CACHE_INTERVAL,
            balancer_endpoint: None,
        }
    }

    /// How long to wait for a first server list before using the
    /// resolver's backends. Default 10 s ([`DEFAULT_FALLBACK_TIMEOUT`]).
    pub fn fallback_timeout(mut self, timeout: Duration) -> Self {
        self.fallback_timeout = timeout;
        self
    }

    /// The deadline of each balancer call. Default none, as gRPC C++'s
    /// `GRPC_ARG_GRPCLB_CALL_TIMEOUT_MS`: the call lasts as long as the
    /// balancer keeps it.
    pub fn call_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.call_timeout = timeout.into();
        self
    }

    /// How long a backend that left the server list keeps its subchannel.
    /// Default 10 s ([`DEFAULT_SUBCHANNEL_CACHE_INTERVAL`]).
    pub fn subchannel_cache_interval(mut self, interval: Duration) -> Self {
        self.subchannel_cache_interval = interval;
        self
    }

    /// Makes the balancer channel's endpoint (its TLS, timeouts and other
    /// settings) from the first balancer. The channel connects to the
    /// balancers in order (pick_first) with that endpoint's settings. By
    /// default: plaintext, with the balancer's name as the authority.
    pub fn balancer_endpoint_with(
        mut self,
        make: impl Fn(&GrpclbBalancer) -> Endpoint + 'static,
    ) -> Self {
        self.balancer_endpoint = Some(Rc::new(make));
        self
    }

    /// The balancer channel for `balancers`, which isn't empty.
    fn balancer_channel(&self, balancers: &[GrpclbBalancer]) -> Channel {
        let first = &balancers[0];
        let template = match &self.balancer_endpoint {
            Some(make) => make(first),
            None => default_endpoint(first),
        };
        let addresses = balancers.iter().map(|b| b.address);
        Channel::balance_with(template, StaticResolver::new(addresses), Policy::PickFirst)
    }
}

/// A plaintext endpoint for `balancer`, with its name as the authority.
fn default_endpoint(balancer: &GrpclbBalancer) -> Endpoint {
    let endpoint = Endpoint::from_shared(format!("http://{}", balancer.address))
        .expect("a socket address makes a URI");
    let origin = format!("http://{}:{}", balancer.name, balancer.address.port());
    match origin.parse::<http::Uri>() {
        Ok(origin) => endpoint.origin(origin),
        Err(_) => endpoint,
    }
}

impl PolicyBuilder for GrpclbPolicy {
    fn name(&self) -> &'static str {
        NAME
    }

    fn parse_config(
        &self,
        config: &Map<String, Value>,
        path: &str,
        registry: &Registry,
        errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        let parsed = config::parse(config, path, errors)?;
        let child = match registry.parse(&parsed.child_policy.json()) {
            Ok(child) => child,
            Err(error) => {
                errors.add(&FieldErrors::field(path, "childPolicy"), error.to_string());
                return None;
            }
        };
        Some(Rc::new(Config {
            policy: self.clone(),
            parsed,
            child,
        }))
    }
}

#[derive(Clone)]
pub(crate) struct Config {
    policy: GrpclbPolicy,
    parsed: Parsed,
    child: Rc<dyn LbConfig>,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrpclbConfig")
            .field("policy", &self.policy)
            .field("parsed", &self.parsed)
            .finish_non_exhaustive()
    }
}

impl Config {
    /// The name sent to the balancer.
    fn service_name(&self) -> &str {
        self.parsed
            .service_name
            .as_deref()
            .unwrap_or(&self.policy.service_name)
    }
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(self.lb(ctx))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl Config {
    /// A new policy of this config.
    fn lb(&self, ctx: &BuildContext) -> GrpclbLb {
        GrpclbLb {
            config: self.clone(),
            child: GracefulSwitch::new(ctx.clone()),
            scratch: Output::default(),
            child_state: None,
            resolver: Err(Status::unavailable("no resolver result yet")),
            balancers: Vec::new(),
            own: Vec::new(),
            inbox: Rc::new(Inbox::new(ctx.waker().clone())),
            stats: Rc::new(Stats::default()),
            generation: 0,
            task: None,
            servers: None,
            list: Rc::new(ServerList::default()),
            asked: Vec::new(),
            cached: Vec::new(),
            fallback: false,
            fallback_at: None,
            seen_list: false,
            last_now: None,
        }
    }
}

struct GrpclbLb {
    config: Config,
    /// The child policy, over the server list's backends or, in fallback,
    /// the resolver's.
    child: GracefulSwitch,
    scratch: Output,
    child_state: Option<PickerUpdate>,
    /// The resolver's last endpoints, for fallback; its error until it
    /// gives some.
    resolver: Result<Vec<EndpointState>, Status>,
    balancers: Vec<GrpclbBalancer>,
    /// The channel's endpoints for the backends asked for.
    own: Vec<EndpointState>,
    inbox: Rc<Inbox>,
    stats: Rc<Stats>,
    /// Counts balancer channels: events of an older one are stale.
    generation: u64,
    task: Option<rt::JoinHandle<()>>,
    /// The balancer's last server list, once one came.
    servers: Option<Vec<Server>>,
    list: Rc<ServerList>,
    /// The backend addresses asked for as own endpoints, in order.
    asked: Vec<SocketAddr>,
    /// Backends that left the server list, kept until then.
    cached: Vec<(SocketAddr, Instant)>,
    /// Using the resolver's backends.
    fallback: bool,
    /// When to fall back if no server list came by then.
    fallback_at: Option<Instant>,
    /// The current balancer call has sent a server list.
    seen_list: bool,
    last_now: Option<Instant>,
}

/// The address of a server list entry, if it has a valid one.
fn address_of(server: &Server) -> Option<SocketAddr> {
    let port = u16::try_from(server.port).ok()?;
    let ip = match server.ip_address.len() {
        4 => IpAddr::V4(Ipv4Addr::from(
            <[u8; 4]>::try_from(&server.ip_address[..]).ok()?,
        )),
        16 => IpAddr::V6(Ipv6Addr::from(
            <[u8; 16]>::try_from(&server.ip_address[..]).ok()?,
        )),
        _ => return None,
    };
    Some(SocketAddr::new(ip, port))
}

mod lb;

#[cfg(test)]
mod tests;

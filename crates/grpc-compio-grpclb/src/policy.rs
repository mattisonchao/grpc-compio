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

use grpc_compio::client::lb::{
    BuildContext, EndpointId, EndpointState, FieldErrors, GracefulSwitch, GrpclbBalancer,
    GrpclbBalancers, LbConfig, LoadBalancer, LoadReport, Output, OwnEndpoints, PickerUpdate,
    Policy, PolicyBuilder, Registry, SubchannelState, Update, config_of,
};
use grpc_compio::client::resolver::{ResolvedEndpoint, StaticResolver};
use grpc_compio::client::{Channel, ChildChannelConfig, Endpoint};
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
/// use grpc_compio::client::lb::Registry;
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

    /// The balancer channel for `balancers`, which isn't empty, with the
    /// parent channel's child channel settings `children` (gRFC A110).
    fn balancer_channel(
        &self,
        balancers: &[GrpclbBalancer],
        children: Option<&ChildChannelConfig>,
    ) -> Channel {
        let first = &balancers[0];
        let template = match &self.balancer_endpoint {
            Some(make) => make(first),
            None => default_endpoint(first),
        };
        let template = match children {
            Some(children) => children.apply(template),
            None => template,
        };
        let addresses = balancers.iter().map(|b| b.address);
        Channel::balance_with(template, StaticResolver::new(addresses), Policy::PickFirst)
    }
}

/// A plaintext endpoint for `balancer`, with its name as the authority.
fn default_endpoint(balancer: &GrpclbBalancer) -> Endpoint {
    let endpoint = Endpoint::from_shared(format!("http://{}", balancer.address))
        .expect("a socket address makes a URI");
    match format!("{}:{}", balancer.name, balancer.address.port()).parse() {
        Ok(authority) => endpoint.authority(authority),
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
            child_channels: ctx.child_channels().cloned(),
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
    /// The settings of the balancer channel (gRFC A110): the parent
    /// channel's child channel settings.
    child_channels: Option<ChildChannelConfig>,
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

impl GrpclbLb {
    /// Starts a balancer call on a new channel to the balancers, if there
    /// are any, ending the last one.
    fn restart_balancer(&mut self) {
        self.generation += 1;
        self.task = None;
        self.seen_list = false;
        if self.balancers.is_empty() {
            return;
        }
        let call = balancer::Call {
            channel: self
                .config
                .policy
                .balancer_channel(&self.balancers, self.child_channels.as_ref()),
            service_name: self.config.service_name().to_owned(),
            timeout: self.config.policy.call_timeout,
            stats: self.stats.clone(),
            inbox: self.inbox.clone(),
            generation: self.generation,
        };
        self.task = Some(rt::spawn(balancer::run(call)));
    }

    /// Asks for the backends of the server list and the cached ones as own
    /// endpoints, when that changes what was asked. Returns whether it did:
    /// the channel then names them in an update.
    fn ask(&mut self, now: Instant, out: &mut Output) -> bool {
        let mut wanted: Vec<SocketAddr> = Vec::new();
        for server in self.servers.iter().flatten() {
            if !server.drop
                && let Some(address) = address_of(server)
                && !wanted.contains(&address)
            {
                wanted.push(address);
            }
        }
        let until = now + self.config.policy.subchannel_cache_interval;
        for gone in self.asked.iter().filter(|a| !wanted.contains(a)) {
            if !self.cached.iter().any(|(a, _)| a == gone) {
                self.cached.push((*gone, until));
            }
        }
        self.cached
            .retain(|(a, at)| !wanted.contains(a) && *at > now);
        let mut asked = wanted;
        asked.extend(self.cached.iter().map(|(a, _)| *a));
        if asked == self.asked {
            return false;
        }
        out.own_endpoints(asked.iter().map(|a| ResolvedEndpoint::new([*a])).collect());
        self.asked = asked;
        true
    }

    /// The server list as entries over the channel's endpoints. Backends
    /// the channel hasn't named yet are left out until it does.
    fn rebuild_list(&mut self) {
        let ids: HashMap<SocketAddr, EndpointId> = self
            .own
            .iter()
            .filter_map(|e| e.addresses.first().map(|a| (*a, e.id)))
            .collect();
        let entries = self
            .servers
            .iter()
            .flatten()
            .filter_map(|server| {
                let token: Rc<str> = server.load_balance_token.as_str().into();
                if server.drop {
                    return Some(Entry::Drop(token));
                }
                let endpoint = *ids.get(&address_of(server)?)?;
                Some(Entry::Backend { endpoint, token })
            })
            .collect();
        self.list = Rc::new(ServerList::new(entries));
    }

    /// Gives the child its endpoints: the resolver's in fallback, the
    /// server list's otherwise. Before either, it has none yet.
    fn update_child(&mut self, now: Instant) {
        let endpoints = if self.fallback {
            self.resolver.clone()
        } else if self.servers.is_some() {
            let by_id: HashMap<EndpointId, &EndpointState> =
                self.own.iter().map(|e| (e.id, e)).collect();
            Ok(self
                .list
                .backends()
                .into_iter()
                .filter_map(|id| by_id.get(&id).map(|e| (*e).clone()))
                .collect())
        } else {
            return;
        };
        let update = Update::new(endpoints, self.config.child.clone());
        // A child that can't use the update publishes why.
        let _ = self.child.update(update, now, &mut self.scratch);
    }

    /// Moves the child's outputs into `out`, and publishes the policy's
    /// picker; falls back when the child fails and the balancer gives no
    /// list.
    fn publish(&mut self, now: Instant, out: &mut Output) {
        if let Some(state) = out.absorb(&mut self.scratch, false) {
            self.child_state = Some(state);
        }
        let failing = matches!(
            self.child_state.as_ref().map(|s| &s.state),
            Some(SubchannelState::TransientFailure(_))
        );
        // gRPC C++: backends that all fail while the balancer call has no
        // list (it ended, or is starting again) mean falling back.
        if failing && !self.fallback && !self.seen_list && self.servers.is_some() {
            self.enter_fallback(now, out);
            return;
        }
        // Before a list or fallback, or before the child spoke: connecting.
        let child = match self.child_state.clone() {
            Some(child) if self.fallback || self.servers.is_some() => child,
            _ => {
                out.publish_fixed(SubchannelState::Connecting);
                return;
            }
        };
        if self.fallback {
            out.publish(child.state, child.picker);
            return;
        }
        let picker = GrpclbPicker {
            list: self.list.clone(),
            child: child.picker,
            mode: self.config.parsed.child_policy,
            stats: self.stats.clone(),
        };
        out.publish(child.state, Rc::new(picker));
    }

    fn enter_fallback(&mut self, now: Instant, out: &mut Output) {
        self.fallback = true;
        self.fallback_at = None;
        self.child_state = None;
        self.update_child(now);
        self.publish(now, out);
    }

    /// Takes what the balancer said.
    fn take_events(&mut self, now: Instant, out: &mut Output) {
        for (generation, event) in self.inbox.take() {
            if generation != self.generation {
                continue;
            }
            match event {
                Event::ServerList(servers) => {
                    self.seen_list = true;
                    self.fallback_at = None;
                    self.fallback = false;
                    self.servers = Some(servers);
                    if self.ask(now, out) {
                        // The channel names the new backends in an update,
                        // which takes the list; calls keep the last picker
                        // until then.
                        continue;
                    }
                    self.rebuild_list();
                    self.child_state = None;
                    self.update_child(now);
                    self.publish(now, out);
                }
                Event::Fallback => {
                    self.fallback_at = None;
                    if !self.fallback {
                        self.enter_fallback(now, out);
                    }
                }
                Event::Ended => {
                    self.seen_list = false;
                    // Before any list, a balancer that fails means falling
                    // back at once.
                    if self.fallback_at.is_some() {
                        self.enter_fallback(now, out);
                    } else {
                        self.publish(now, out);
                    }
                }
            }
        }
    }
}

impl LoadBalancer for GrpclbLb {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        let first = self.last_now.is_none();
        let renamed = config.service_name() != self.config.service_name();
        self.config = config;
        self.last_now = Some(now);
        if first {
            self.fallback_at = Some(now + self.config.policy.fallback_timeout);
        }
        match update.endpoints {
            Ok(list) => self.resolver = Ok(list),
            Err(status) if self.resolver.is_err() => self.resolver = Err(status),
            Err(_) => {}
        }
        self.own = update
            .attributes
            .get::<OwnEndpoints>()
            .map(|own| own.endpoints.clone())
            .unwrap_or_default();
        let balancers = update
            .attributes
            .get::<GrpclbBalancers>()
            .map(|b| b.balancers.clone())
            .unwrap_or_default();
        if balancers != self.balancers || renamed || first {
            self.balancers = balancers;
            self.restart_balancer();
        }
        self.take_events(now, out);
        if self.balancers.is_empty() && !self.fallback {
            // No balancer to ask: the resolver's backends, at once.
            self.enter_fallback(now, out);
            return Ok(());
        }
        self.rebuild_list();
        self.update_child(now);
        self.publish(now, out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        self.child.endpoint_state(id, state, now, &mut self.scratch);
        if self.scratch.state.is_some() {
            self.publish(now, out);
        } else {
            out.absorb(&mut self.scratch, false);
        }
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        self.child.load_report(id, report, now, &mut self.scratch);
        self.publish(now, out);
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        self.child.exit_idle(now, &mut self.scratch);
        self.publish(now, out);
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        self.last_now = Some(now);
        self.take_events(now, out);
        if self.child.poll_timeout().is_some_and(|at| at <= now) {
            self.child.timer(now, &mut self.scratch);
            self.publish(now, out);
        }
        if self.cached.iter().any(|(_, at)| *at <= now) {
            // The channel's update without them follows.
            self.ask(now, out);
        }
        if self.fallback_at.is_some_and(|at| at <= now) {
            self.enter_fallback(now, out);
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        let events = self.last_now.filter(|_| self.inbox.pending());
        let cache = self.cached.iter().map(|(_, at)| *at).min();
        [events, self.fallback_at, cache, self.child.poll_timeout()]
            .into_iter()
            .flatten()
            .min()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ChildPolicy;

    #[test]
    fn addresses_of_server_list_entries() {
        let server = |ip: Vec<u8>, port: i32| Server {
            ip_address: ip,
            port,
            ..Server::default()
        };
        assert_eq!(
            address_of(&server(vec![10, 0, 0, 1], 80)),
            Some("10.0.0.1:80".parse().unwrap())
        );
        let mut v6 = vec![0; 16];
        v6[15] = 1;
        assert_eq!(
            address_of(&server(v6, 443)),
            Some("[::1]:443".parse().unwrap())
        );
        assert_eq!(address_of(&server(vec![1, 2, 3], 80)), None);
        assert_eq!(address_of(&server(vec![10, 0, 0, 1], -1)), None);
        assert_eq!(address_of(&server(vec![10, 0, 0, 1], 70000)), None);
    }

    #[test]
    fn the_default_balancer_endpoint_names_the_balancer() {
        let balancer = GrpclbBalancer::new("10.0.0.5:9000".parse().unwrap(), "lb.example.com");
        let endpoint = default_endpoint(&balancer);
        assert_eq!(endpoint.uri().to_string(), "http://10.0.0.5:9000/");
        let odd = GrpclbBalancer::new("10.0.0.5:9000".parse().unwrap(), "not a host");
        assert_eq!(
            default_endpoint(&odd).uri().to_string(),
            "http://10.0.0.5:9000/"
        );
    }

    #[test]
    fn the_config_names_the_service_or_the_policy_does() {
        let registry = {
            let mut r = Registry::default();
            r.register(
                GrpclbPolicy::new("target.example.com").call_timeout(Duration::from_secs(5)),
            );
            r
        };
        let parse = |json: &str| {
            registry
                .parse(&serde_json::from_str(json).unwrap())
                .unwrap()
        };
        let config: Config = config_of(&*parse(r#"[{"grpclb": {}}]"#), NAME).unwrap();
        assert_eq!(config.service_name(), "target.example.com");
        assert_eq!(config.parsed.child_policy, ChildPolicy::RoundRobin);
        let config: Config =
            config_of(&*parse(r#"[{"grpclb": {"serviceName": "svc"}}]"#), NAME).unwrap();
        assert_eq!(config.service_name(), "svc");
        assert!(format!("{config:?}").contains("svc"));
        assert!(
            registry
                .parse(&serde_json::from_str(r#"[{"grpclb": {"serviceName": 1}}]"#).unwrap())
                .is_err()
        );
    }

    #[test]
    fn without_balancers_the_child_runs_over_the_resolver_endpoints() {
        let mut registry = Registry::default();
        registry.register(GrpclbPolicy::new("svc"));
        let config = registry
            .parse(&serde_json::from_str(r#"[{"grpclb": {}}]"#).unwrap())
            .unwrap();
        let mut lb = config.build(&BuildContext::detached(1));
        let now = Instant::now();
        let mut out = Output::default();
        let endpoints = vec![EndpointState::new(1, "10.0.0.1:443")];
        lb.update(Update::new(Ok(endpoints), config.clone()), now, &mut out)
            .unwrap();
        // round_robin connects its endpoint.
        assert_eq!(out.connect, [1]);
        lb.endpoint_state(1, &SubchannelState::Connecting, now, &mut out);
        lb.endpoint_state(1, &SubchannelState::Ready, now, &mut out);
        assert!(out.state.take().unwrap().state.is_ready());
        lb.load_report(1, &LoadReport::default(), now, &mut out);
        lb.exit_idle(now, &mut out);
        assert_eq!(lb.poll_timeout(), None);
        lb.timer(now, &mut out);
        // A resolver error keeps the endpoints.
        lb.update(
            Update::new(Err(Status::unavailable("down")), config.clone()),
            now,
            &mut out,
        )
        .unwrap();
        assert!(out.state.take().is_none_or(|s| s.state.is_ready()));
        // A policy of another name is refused.
        let other = Registry::default()
            .parse(&serde_json::from_str(r#"[{"round_robin": {}}]"#).unwrap())
            .unwrap();
        assert!(
            lb.update(Update::new(Ok(Vec::new()), other), now, &mut out)
                .is_err()
        );
        // A first update that is an error fails calls with it.
        let mut lb = config.build(&BuildContext::detached(1));
        let _ = lb.update(
            Update::new(Err(Status::unavailable("down")), config),
            now,
            &mut out,
        );
        assert!(matches!(
            out.state.take().unwrap().state,
            SubchannelState::TransientFailure(_)
        ));
    }

    /// The grpclb config of `json`, with `registry`'s policies.
    fn config_with(registry: &mut Registry, json: &str) -> Rc<dyn LbConfig> {
        registry.register(GrpclbPolicy::new("svc"));
        registry
            .parse(&serde_json::from_str(json).unwrap())
            .unwrap()
    }

    #[test]
    fn a_child_policy_the_registry_refuses_is_a_config_error() {
        /// A `pick_first` that takes no config.
        struct Picky;

        impl PolicyBuilder for Picky {
            fn name(&self) -> &'static str {
                "pick_first"
            }

            fn parse_config(
                &self,
                _: &Map<String, Value>,
                path: &str,
                _: &Registry,
                errors: &mut FieldErrors,
            ) -> Option<Rc<dyn LbConfig>> {
                errors.add(path, "no");
                None
            }
        }

        let mut registry = Registry::default();
        registry.register(Picky);
        registry.register(GrpclbPolicy::new("svc"));
        let json = r#"[{"grpclb": {"childPolicy": [{"pick_first": {}}]}}]"#;
        let error = registry
            .parse(&serde_json::from_str(json).unwrap())
            .unwrap_err();
        assert!(error.to_string().contains("childPolicy"), "{error}");
    }

    #[test]
    fn events_of_an_older_balancer_call_are_ignored() {
        let config = config_with(&mut Registry::default(), r#"[{"grpclb": {}}]"#);
        let config: Config = config_of(&*config, NAME).unwrap();
        let mut lb = config.lb(&BuildContext::detached(1));
        let now = Instant::now();
        let mut out = Output::default();
        lb.generation = 5;
        lb.inbox.push(4, Event::ServerList(Vec::new()));
        lb.inbox.push(4, Event::Fallback);
        lb.last_now = Some(now);
        assert_eq!(lb.poll_timeout(), Some(now), "events to take");
        lb.timer(now, &mut out);
        assert!(lb.servers.is_none() && !lb.fallback);
        // A second fallback order changes nothing.
        lb.inbox.push(5, Event::Fallback);
        lb.inbox.push(5, Event::Fallback);
        lb.timer(now, &mut out);
        assert!(lb.fallback);
    }

    #[test]
    fn the_child_policy_s_timers_run() {
        let json = r#"[{"grpclb": {"childPolicy": [{"pick_first": {}}]}}]"#;
        let config = config_with(&mut Registry::default(), json);
        let mut lb = config.build(&BuildContext::detached(1));
        let now = Instant::now();
        let mut out = Output::default();
        let endpoints = vec![
            EndpointState::new(1, "10.0.0.1:443"),
            EndpointState::new(2, "10.0.0.2:443"),
        ];
        // No balancers: pick_first over the resolver's endpoints.
        lb.update(Update::new(Ok(endpoints), config), now, &mut out)
            .unwrap();
        lb.exit_idle(now, &mut out);
        lb.endpoint_state(1, &SubchannelState::Connecting, now, &mut out);
        // pick_first tries the next endpoint after its attempt delay.
        let at = lb.poll_timeout().expect("pick_first's attempt delay");
        out.connect.clear();
        lb.timer(at, &mut out);
        assert_eq!(out.connect, [2]);
    }
}

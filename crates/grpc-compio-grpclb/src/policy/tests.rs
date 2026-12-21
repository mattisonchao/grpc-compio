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
        r.register(GrpclbPolicy::new("target.example.com").call_timeout(Duration::from_secs(5)));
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

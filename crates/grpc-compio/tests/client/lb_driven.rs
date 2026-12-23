//! Load-balancing policies driven by hand through the public `client::lb`
//! API, without a channel: `outlier_detection_experimental` around a child
//! that keeps timers, and the accessors of a pick's arguments and result.

use std::time::{Duration, Instant};

use grpc_compio::Status;
use grpc_compio::client::__internal::{
    BuildContext, EndpointState, Output, OverrideHost, PickArgs, Picked, PolicyWaker, Registry,
    Update,
};
use grpc_compio::client::lb::{LoadReport, SubchannelState};
use grpc_compio::metadata::MetadataMap;

const NAME: &str = "outlier_detection_experimental";

/// Both ejection algorithms, around weighted_round_robin, whose weight
/// updates are timers of its own.
const CONFIG: &str = r#"[{"outlier_detection_experimental": {
    "interval": "1s", "baseEjectionTime": "30s", "maxEjectionPercent": 50,
    "successRateEjection": {"stdevFactor": 1900, "enforcementPercentage": 100,
        "minimumHosts": 2, "requestVolume": 10},
    "failurePercentageEjection": {"threshold": 50, "enforcementPercentage": 100,
        "minimumHosts": 2, "requestVolume": 10},
    "childPolicy": [{"weighted_round_robin": {"enableOobLoadReport": false,
        "weightUpdatePeriod": "0.1s", "blackoutPeriod": "0s"}}]}}]"#;

fn endpoints(ids: &[u64]) -> Vec<EndpointState> {
    ids.iter()
        .map(|&id| EndpointState::new(id, format!("e{id}")))
        .collect()
}

#[test]
fn outlier_detection_passes_through_what_it_doesnt_track() {
    let registry = Registry::default();
    let config = registry.parse_json(CONFIG).unwrap();
    let ctx = BuildContext::new(7, PolicyWaker::detached());
    assert!(registry.get(NAME).is_some());
    let mut policy = config.build(&ctx);
    let start = Instant::now();
    let mut out = Output::default();

    // A resolver error before any endpoints: nothing tracked, and the
    // child hasn't published yet, so there is nothing to wrap either.
    let error = Update::new(Err(Status::unavailable("no addresses")), config.clone());
    let _ = policy.update(error, start, &mut out);

    let update = Update::new(Ok(endpoints(&[1, 2])), config.clone());
    policy.update(update, start, &mut out).unwrap();
    for id in [1, 2] {
        policy.endpoint_state(id, &SubchannelState::Ready, start, &mut out);
    }
    assert!(out.state.is_some());

    // A state for an endpoint it doesn't track changes nothing.
    policy.endpoint_state(99, &SubchannelState::Ready, start, &mut out);
    // Load reports and exiting idle go to the child.
    policy.load_report(1, &LoadReport::default(), start, &mut out);
    policy.exit_idle(start, &mut out);

    // A resolver error keeps the endpoints it tracks.
    let error = Update::new(Err(Status::unavailable("lookup failed")), config.clone());
    let _ = policy.update(error, start, &mut out);

    // Not yet time for a sweep or the child's timer.
    policy.timer(start, &mut out);
    // Later, both are due: the sweep finds no endpoint with enough calls
    // for either algorithm, and the child updates its weights.
    let later = start + Duration::from_secs(2);
    assert!(policy.poll_timeout().is_some_and(|at| at <= later));
    policy.timer(later, &mut out);
    assert!(out.state.is_some());
}

#[test]
fn a_picks_arguments_and_result_say_what_they_carry() {
    let metadata = MetadataMap::new();
    let mut extensions = http::Extensions::new();
    let args = PickArgs::new("/s.S/M", &metadata, &extensions);
    assert_eq!(args.override_host(), None);
    extensions.insert(OverrideHost("10.0.0.1:443".to_owned()));
    let args = PickArgs::new("/s.S/M", &metadata, &extensions);
    assert_eq!(
        args.override_host().and_then(OverrideHost::address),
        Some("10.0.0.1:443".parse().unwrap())
    );

    let picked = Picked::new(3);
    assert_eq!(picked.authority(), None);
    let picked = picked.with_authority("example.com:8443".parse().unwrap());
    assert_eq!(picked.authority().unwrap().as_str(), "example.com:8443");
}

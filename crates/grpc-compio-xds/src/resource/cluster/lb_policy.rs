//! The cluster's load-balancing policy: the legacy field, or a LoadBalancingPolicy list (gRFC A52).

#[allow(clippy::wildcard_imports)]
use super::*;

pub(super) fn validate_lb_policy(c: &cluster_pb::Cluster) -> VResult<LbPolicy> {
    use cluster_pb::cluster::LbPolicy as Legacy;
    if let Some(policy) = &c.load_balancing_policy {
        return from_policy_list(policy, 0);
    }
    match Legacy::try_from(c.lb_policy) {
        Ok(Legacy::RoundRobin) => Ok(LbPolicy::WrrLocality(Box::new(LbPolicy::RoundRobin))),
        Ok(Legacy::RingHash) => {
            use cluster_pb::cluster::LbConfig;
            let (min, max) = match &c.lb_config {
                Some(LbConfig::RingHashLbConfig(rh)) => {
                    use cluster_pb::cluster::ring_hash_lb_config::HashFunction;
                    if HashFunction::try_from(rh.hash_function) != Ok(HashFunction::XxHash) {
                        bail!("ring hash: only XX_HASH is supported");
                    }
                    (rh.minimum_ring_size, rh.maximum_ring_size)
                }
                _ => (None, None),
            };
            ring_hash(min, max)
        }
        Ok(Legacy::LeastRequest) => {
            use cluster_pb::cluster::LbConfig;
            let choice_count = match &c.lb_config {
                Some(LbConfig::LeastRequestLbConfig(lr)) => lr.choice_count,
                _ => None,
            };
            Ok(LbPolicy::WrrLocality(Box::new(least_request(
                choice_count,
            )?)))
        }
        Ok(other) => bail!("unsupported lb_policy {other:?}"),
        Err(_) => bail!("unknown lb_policy {}", c.lb_policy),
    }
}

pub(super) fn ring_hash(min: Option<u64>, max: Option<u64>) -> VResult<LbPolicy> {
    let min_ring_size = min.unwrap_or(DEFAULT_MIN_RING_SIZE);
    let max_ring_size = max.unwrap_or(MAX_RING_SIZE);
    if min_ring_size == 0 || min_ring_size > MAX_RING_SIZE || max_ring_size > MAX_RING_SIZE {
        bail!("ring hash: ring sizes must be in 1..={MAX_RING_SIZE}");
    }
    if min_ring_size > max_ring_size {
        bail!("ring hash: minimum_ring_size {min_ring_size} > maximum_ring_size {max_ring_size}");
    }
    Ok(LbPolicy::RingHash {
        min_ring_size,
        max_ring_size,
    })
}

pub(super) fn least_request(choice_count: Option<u32>) -> VResult<LbPolicy> {
    let choice_count = choice_count.unwrap_or(2);
    if choice_count < 2 {
        bail!("least request: choice_count must be at least 2");
    }
    Ok(LbPolicy::LeastRequest { choice_count })
}

/// The first supported policy of a `LoadBalancingPolicy` list ([gRFC A52]).
///
/// [gRFC A52]: https://github.com/grpc/proposal/blob/master/A52-xds-custom-lb-policies.md
pub(super) fn from_policy_list(
    list: &cluster_pb::LoadBalancingPolicy,
    depth: usize,
) -> VResult<LbPolicy> {
    if depth >= MAX_LB_POLICY_DEPTH {
        bail!("load_balancing_policy nests more than {MAX_LB_POLICY_DEPTH} deep");
    }
    for (i, p) in list.policies.iter().enumerate() {
        let any = p
            .typed_extension_config
            .as_ref()
            .and_then(|e| e.typed_config.as_ref())
            .ok_or_else(|| ValidationError::new(format!("policies[{i}] has no typed_config")))?;
        let (tn, bytes) = extension_type(any)?;
        let Some(bytes) = bytes else {
            // Custom policies in a TypedStruct are not supported here.
            continue;
        };
        let at = |e: ValidationError| e.at(format!("policies[{i}] {tn}"));
        let policy = match tn.as_str() {
            "envoy.extensions.load_balancing_policies.round_robin.v3.RoundRobin" => {
                LbPolicy::RoundRobin
            }
            "envoy.extensions.load_balancing_policies.pick_first.v3.PickFirst" => {
                let pf: lb_pb::pick_first::v3::PickFirst =
                    decode_msg(bytes, "PickFirst").map_err(at)?;
                LbPolicy::PickFirst {
                    shuffle_address_list: pf.shuffle_address_list,
                }
            }
            "envoy.extensions.load_balancing_policies.ring_hash.v3.RingHash" => {
                let rh: lb_pb::ring_hash::v3::RingHash =
                    decode_msg(bytes, "RingHash").map_err(at)?;
                use lb_pb::ring_hash::v3::ring_hash::HashFunction;
                match HashFunction::try_from(rh.hash_function) {
                    Ok(HashFunction::DefaultHash) | Ok(HashFunction::XxHash) => {}
                    _ => return Err(at(ValidationError::new("only XX_HASH is supported"))),
                }
                ring_hash(rh.minimum_ring_size, rh.maximum_ring_size).map_err(at)?
            }
            "envoy.extensions.load_balancing_policies.least_request.v3.LeastRequest" => {
                let lr: lb_pb::least_request::v3::LeastRequest =
                    decode_msg(bytes, "LeastRequest").map_err(at)?;
                least_request(lr.choice_count).map_err(at)?
            }
            "envoy.extensions.load_balancing_policies.client_side_weighted_round_robin.v3.ClientSideWeightedRoundRobin" =>
            {
                let w: lb_pb::client_side_weighted_round_robin::v3::ClientSideWeightedRoundRobin =
                    decode_msg(bytes, "ClientSideWeightedRoundRobin").map_err(at)?;
                weighted_round_robin(&w).map_err(at)?
            }
            "envoy.extensions.load_balancing_policies.wrr_locality.v3.WrrLocality" => {
                let w: lb_pb::wrr_locality::v3::WrrLocality =
                    decode_msg(bytes, "WrrLocality").map_err(at)?;
                let child = w
                    .endpoint_picking_policy
                    .as_ref()
                    .ok_or_else(|| at(ValidationError::new("no endpoint_picking_policy")))?;
                LbPolicy::WrrLocality(Box::new(from_policy_list(child, depth + 1).map_err(at)?))
            }
            _ => continue,
        };
        return Ok(policy);
    }
    bail!("no supported policy in load_balancing_policy")
}

pub(super) fn weighted_round_robin(
    w: &lb_pb::client_side_weighted_round_robin::v3::ClientSideWeightedRoundRobin,
) -> VResult<LbPolicy> {
    let d = |v: &Option<prost_types::Duration>, default: Duration, field: &str| {
        v.as_ref()
            .map(duration)
            .transpose()
            .map(|d| d.unwrap_or(default))
            .map_err(|e| e.at(field))
    };
    let error_utilization_penalty = w.error_utilization_penalty.unwrap_or(1.0);
    if error_utilization_penalty.is_nan() || error_utilization_penalty < 0.0 {
        bail!("error_utilization_penalty must not be negative");
    }
    Ok(LbPolicy::WeightedRoundRobin(WeightedRoundRobinConfig {
        enable_oob_load_report: w.enable_oob_load_report.unwrap_or(false),
        metric_names_for_computing_utilization: w.metric_names_for_computing_utilization.clone(),
        oob_reporting_period: d(
            &w.oob_reporting_period,
            Duration::from_secs(10),
            "oob_reporting_period",
        )?,
        blackout_period: d(
            &w.blackout_period,
            Duration::from_secs(10),
            "blackout_period",
        )?,
        weight_expiration_period: d(
            &w.weight_expiration_period,
            Duration::from_secs(180),
            "weight_expiration_period",
        )?,
        weight_update_period: d(
            &w.weight_update_period,
            Duration::from_secs(1),
            "weight_update_period",
        )?
        .max(Duration::from_millis(100)),
        error_utilization_penalty,
    }))
}

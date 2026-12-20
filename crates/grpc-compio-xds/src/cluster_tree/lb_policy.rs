use serde_json::{Value, json};

use crate::resource::cluster::{LbPolicy, OutlierDetection};

/// An endpoint policy in `loadBalancingConfig` form.
pub fn lb_policy_json(p: &LbPolicy) -> Value {
    match p {
        LbPolicy::RoundRobin => json!({"round_robin": {}}),
        LbPolicy::PickFirst {
            shuffle_address_list,
        } => json!({"pick_first": {"shuffleAddressList": shuffle_address_list}}),
        LbPolicy::RingHash {
            min_ring_size,
            max_ring_size,
        } => json!({"ring_hash_experimental": {
            "minRingSize": min_ring_size, "maxRingSize": max_ring_size}}),
        LbPolicy::LeastRequest { choice_count } => {
            json!({"least_request_experimental": {"choiceCount": choice_count}})
        }
        LbPolicy::WeightedRoundRobin(w) => json!({"weighted_round_robin": {
            "enableOobLoadReport": w.enable_oob_load_report,
            "oobReportingPeriod": duration_json(w.oob_reporting_period),
            "blackoutPeriod": duration_json(w.blackout_period),
            "weightExpirationPeriod": duration_json(w.weight_expiration_period),
            "weightUpdatePeriod": duration_json(w.weight_update_period),
            "errorUtilizationPenalty": w.error_utilization_penalty,
            "metricNamesForComputingUtilization": w.metric_names_for_computing_utilization,
        }}),
        LbPolicy::WrrLocality(child) => {
            json!({"wrr_locality_experimental": {"childPolicy": [lb_policy_json(child)]}})
        }
    }
}

fn duration_json(d: std::time::Duration) -> String {
    if d.subsec_nanos() == 0 {
        format!("{}s", d.as_secs())
    } else {
        format!("{}.{:09}s", d.as_secs(), d.subsec_nanos())
    }
}

pub(super) fn outlier_json(od: &OutlierDetection, child: Value) -> Value {
    let mut v = json!({
        "interval": duration_json(od.interval),
        "baseEjectionTime": duration_json(od.base_ejection_time),
        "maxEjectionTime": duration_json(od.max_ejection_time),
        "maxEjectionPercent": od.max_ejection_percent,
        "childPolicy": [child],
    });
    if let Some(s) = &od.success_rate {
        v["successRateEjection"] = json!({
            "stdevFactor": s.stdev_factor,
            "enforcementPercentage": s.enforcement_percentage,
            "minimumHosts": s.minimum_hosts,
            "requestVolume": s.request_volume,
        });
    }
    if let Some(f) = &od.failure_percentage {
        v["failurePercentageEjection"] = json!({
            "threshold": f.threshold,
            "enforcementPercentage": f.enforcement_percentage,
            "minimumHosts": f.minimum_hosts,
            "requestVolume": f.request_volume,
        });
    }
    v
}

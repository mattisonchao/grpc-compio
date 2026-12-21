//! Outlier detection (gRFC A50).

#[allow(clippy::wildcard_imports)]
use super::*;

pub(super) fn validate_outlier_detection(
    o: &cluster_pb::OutlierDetection,
) -> VResult<OutlierDetection> {
    let d = |v: &Option<prost_types::Duration>, default: u64, field: &str| {
        v.as_ref()
            .map(duration)
            .transpose()
            .map(|d| d.unwrap_or(Duration::from_secs(default)))
            .map_err(|e| e.at(field))
    };
    let pct = |v: Option<u32>, default: u32, field: &str| -> VResult<u32> {
        let v = v.unwrap_or(default);
        if v > 100 {
            bail!("{field} {v} is over 100");
        }
        Ok(v)
    };
    let interval = d(&o.interval, 10, "interval")?;
    let base_ejection_time = d(&o.base_ejection_time, 30, "base_ejection_time")?;
    let max_ejection_time =
        d(&o.max_ejection_time, 300, "max_ejection_time")?.max(base_ejection_time);
    let max_ejection_percent = pct(o.max_ejection_percent, 10, "max_ejection_percent")?;

    let sr_enforcement = pct(o.enforcing_success_rate, 100, "enforcing_success_rate")?;
    let success_rate = (sr_enforcement > 0).then_some(SuccessRateEjection {
        stdev_factor: o.success_rate_stdev_factor.unwrap_or(1900),
        enforcement_percentage: sr_enforcement,
        minimum_hosts: o.success_rate_minimum_hosts.unwrap_or(5),
        request_volume: o.success_rate_request_volume.unwrap_or(100),
    });
    let fp_enforcement = pct(
        o.enforcing_failure_percentage,
        0,
        "enforcing_failure_percentage",
    )?;
    let threshold = pct(
        o.failure_percentage_threshold,
        85,
        "failure_percentage_threshold",
    )?;
    let failure_percentage = (fp_enforcement > 0).then_some(FailurePercentageEjection {
        threshold,
        enforcement_percentage: fp_enforcement,
        minimum_hosts: o.failure_percentage_minimum_hosts.unwrap_or(5),
        request_volume: o.failure_percentage_request_volume.unwrap_or(50),
    });
    Ok(OutlierDetection {
        interval,
        base_ejection_time,
        max_ejection_time,
        max_ejection_percent,
        success_rate,
        failure_percentage,
    })
}

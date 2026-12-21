use super::*;

pub(super) fn percent(value: &Value, path: &str, errors: &mut Errors) -> Option<u32> {
    let n = json::unsigned(value, path, errors)?;
    if n > 100 {
        errors.add(path, "must be at most 100");
        return None;
    }
    Some(n as u32)
}

pub(super) fn count(value: &Value, path: &str, errors: &mut Errors) -> Option<u64> {
    json::unsigned(value, path, errors)
}

impl PolicyBuilder for Builder {
    fn name(&self) -> &'static str {
        NAME
    }

    fn parse_config(
        &self,
        config: &Map<String, Value>,
        path: &str,
        registry: &Registry,
        errors: &mut Errors,
    ) -> Option<Rc<dyn LbConfig>> {
        let duration = |key: &str, default: u64, errors: &mut Errors| {
            optional(config, key, path, errors, json::duration)
                .unwrap_or(Duration::from_secs(default))
        };
        let interval = duration("interval", 10, errors);
        let base_ejection_time = duration("baseEjectionTime", 30, errors);
        let max_ejection_time = duration("maxEjectionTime", 300, errors).max(base_ejection_time);
        let max_ejection_percent =
            optional(config, "maxEjectionPercent", path, errors, percent).unwrap_or(10);
        let success_rate = optional(config, "successRateEjection", path, errors, |v, p, e| {
            let o = json::object(v, p, e)?;
            Some(SuccessRate {
                stdev_factor: optional(o, "stdevFactor", p, e, count).unwrap_or(1900),
                enforcement_percentage: optional(o, "enforcementPercentage", p, e, percent)
                    .unwrap_or(100),
                minimum_hosts: optional(o, "minimumHosts", p, e, count).unwrap_or(5),
                request_volume: optional(o, "requestVolume", p, e, count).unwrap_or(100),
            })
        });
        let failure_percentage = optional(
            config,
            "failurePercentageEjection",
            path,
            errors,
            |v, p, e| {
                let o = json::object(v, p, e)?;
                Some(FailurePercentage {
                    threshold: optional(o, "threshold", p, e, percent).unwrap_or(85),
                    enforcement_percentage: optional(o, "enforcementPercentage", p, e, percent)
                        .unwrap_or(0),
                    minimum_hosts: optional(o, "minimumHosts", p, e, count).unwrap_or(5),
                    request_volume: optional(o, "requestVolume", p, e, count).unwrap_or(50),
                })
            },
        );
        let child = match json::required(config, "childPolicy", path, errors) {
            Some(list) => registry.parse_list(list, &json::field(path, "childPolicy"), errors),
            None => None,
        }?;
        Some(Rc::new(Config {
            interval,
            base_ejection_time,
            max_ejection_time,
            max_ejection_percent,
            success_rate,
            failure_percentage,
            child,
        }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct SuccessRate {
    /// Endpoints below `mean - stdev * stdev_factor / 1000` are outliers.
    pub(super) stdev_factor: u64,
    pub(super) enforcement_percentage: u32,
    pub(super) minimum_hosts: u64,
    pub(super) request_volume: u64,
}

#[derive(Debug, Clone)]
pub(super) struct FailurePercentage {
    /// Endpoints whose failure percentage is above this are outliers.
    pub(super) threshold: u32,
    pub(super) enforcement_percentage: u32,
    pub(super) minimum_hosts: u64,
    pub(super) request_volume: u64,
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    pub(super) interval: Duration,
    pub(super) base_ejection_time: Duration,
    /// At least `base_ejection_time`.
    pub(super) max_ejection_time: Duration,
    pub(super) max_ejection_percent: u32,
    pub(super) success_rate: Option<SuccessRate>,
    pub(super) failure_percentage: Option<FailurePercentage>,
    pub(super) child: Rc<dyn LbConfig>,
}

impl Config {
    pub(super) fn ejects(&self) -> bool {
        self.success_rate.is_some() || self.failure_percentage.is_some()
    }
}

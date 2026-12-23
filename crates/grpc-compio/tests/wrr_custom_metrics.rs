//! weighted_round_robin's custom utilization metrics behind their
//! experiment variable, `GRPC_EXPERIMENTAL_WRR_CUSTOM_METRICS`: checked in
//! a child process, since the environment is process-wide.

use grpc_compio::client::__internal::Registry;

const WRR_CUSTOM_METRICS: &str = "GRPC_EXPERIMENTAL_WRR_CUSTOM_METRICS";

/// With the experiment on, weighted_round_robin reads
/// `metricNamesForComputingUtilization`, and rejects a malformed one.
#[test]
fn wrr_custom_metrics_behind_their_experiment() {
    if std::env::var_os("GRPC_COMPIO_TEST_CHILD").is_some() {
        let registry = Registry::default();
        let wrr = |names: &str| {
            registry.parse_json(&format!(
                r#"[{{"weighted_round_robin": {{"metricNamesForComputingUtilization": {names}}}}}]"#
            ))
        };
        assert!(wrr(r#"["named_metrics.a", "utilization.b"]"#).is_ok());
        assert!(wrr("5").is_err());
        assert!(wrr("[5]").is_err());
        return;
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "wrr_custom_metrics_behind_their_experiment",
            "--test-threads=1",
        ])
        .env("GRPC_COMPIO_TEST_CHILD", "1")
        .env(WRR_CUSTOM_METRICS, "true")
        .status()
        .unwrap();
    assert!(status.success());
}

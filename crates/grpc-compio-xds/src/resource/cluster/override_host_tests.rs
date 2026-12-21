use super::tests::eds_cluster;
use super::*;
use crate::pb::envoy::config::core::v3 as core_pb;

fn statuses(c: cluster_pb::Cluster) -> VResult<Vec<HealthStatus>> {
    let (_, r) = decode(&c.encode_to_vec(), &DecodeContext::default()).unwrap();
    r.map(|c| c.override_host_status)
}

#[test]
fn override_host_statuses() {
    assert_eq!(
        statuses(eds_cluster("c", "")).unwrap(),
        vec![HealthStatus::Unknown, HealthStatus::Healthy]
    );
    let mut c = eds_cluster("c", "");
    c.common_lb_config = Some(cluster_pb::cluster::CommonLbConfig {
        override_host_status: Some(core_pb::HealthStatusSet {
            statuses: vec![
                core_pb::HealthStatus::Draining as i32,
                core_pb::HealthStatus::Unhealthy as i32,
                core_pb::HealthStatus::Draining as i32,
            ],
        }),
        ..Default::default()
    });
    assert_eq!(statuses(c.clone()).unwrap(), vec![HealthStatus::Draining]);
    c.common_lb_config
        .as_mut()
        .unwrap()
        .override_host_status
        .as_mut()
        .unwrap()
        .statuses
        .push(99);
    assert!(statuses(c).is_err());
}

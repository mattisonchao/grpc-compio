//! CDS: clusters ([gRFC A27]; aggregate and logical DNS clusters from
//! [gRFC A37]'s successor A75; TLS from [gRFC A29]; ring hash from
//! [gRFC A42]; least request from A48; outlier detection from A50; LB policy
//! extensions from A52).
//!
//! [gRFC A27]: https://github.com/grpc/proposal/blob/master/A27-xds-global-load-balancing.md
//! [gRFC A29]: https://github.com/grpc/proposal/blob/master/A29-xds-tls-security.md
//! [gRFC A37]: https://github.com/grpc/proposal/blob/master/A37-xds-aggregate-and-logical-dns-clusters.md
//! [gRFC A42]: https://github.com/grpc/proposal/blob/master/A42-xds-ring-hash-lb-policy.md

use std::collections::BTreeSet;
use std::time::Duration;

use prost::Message;

use super::endpoint::{HealthStatus, host_port};
use super::matcher::StringMatcher;
use super::metadata::{self, Metadata};
use super::{
    DecodeContext, VResult, ValidationError, bail, check_config_source, decode_msg, duration,
    extension_type, type_name,
};
use crate::pb::envoy::config::cluster::v3 as cluster_pb;
use crate::pb::envoy::extensions::load_balancing_policies as lb_pb;
use crate::pb::envoy::extensions::transport_sockets::http_11_proxy::v3 as http_11_pb;
use crate::pb::envoy::extensions::transport_sockets::tls::v3 as tls_pb;

const AGGREGATE_CLUSTER_NAME: &str = "envoy.clusters.aggregate";
const AGGREGATE_CONFIG_TYPE: &str = "envoy.extensions.clusters.aggregate.v3.ClusterConfig";
const UPSTREAM_TLS_TYPE: &str = "envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext";
/// The transport socket that tunnels through an HTTP proxy (gRFC A86).
const HTTP_11_PROXY_TYPE: &str =
    "envoy.extensions.transport_sockets.http_11_proxy.v3.Http11ProxyUpstreamTransport";
const DEFAULT_MAX_REQUESTS: u32 = 1024;
const MAX_RING_SIZE: u64 = 8 * 1024 * 1024;
const DEFAULT_MIN_RING_SIZE: u64 = 1024;
const MAX_LB_POLICY_DEPTH: usize = 16;

/// A validated cluster.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Cluster {
    /// The resource name.
    pub name: String,
    /// How its endpoints are found.
    pub kind: ClusterKind,
    /// The load-balancing policy over its endpoints.
    pub lb_policy: LbPolicy,
    /// The most calls in flight to the cluster at once
    /// (`circuit_breakers`, default priority). Defaults to 1024.
    pub max_concurrent_requests: u32,
    /// Outlier detection, when configured.
    pub outlier_detection: Option<OutlierDetection>,
    /// TLS to the endpoints, when configured.
    pub upstream_tls: Option<UpstreamTls>,
    /// Whether endpoints with a proxy address in their metadata are reached
    /// through that proxy with HTTP CONNECT: the transport socket is an
    /// `Http11ProxyUpstreamTransport` (gRFC A86). Its nested transport
    /// socket gives [`upstream_tls`](Self::upstream_tls).
    pub http_connect: bool,
    /// The cluster's metadata (gRFC A83).
    pub metadata: Metadata,
    /// Whether load reports go to the management server this cluster came
    /// from (`lrs_server` set to `self`).
    pub lrs_to_self: bool,
    /// The ORCA metrics its load reports carry (`lrs_report_endpoint_metrics`,
    /// gRFC A85).
    pub lrs_report_endpoint_metrics: MetricPropagation,
    /// The endpoint health statuses a stateful session may still send
    /// calls to (gRFC A55). Defaults to unknown and healthy.
    pub override_host_status: Vec<HealthStatus>,
}

/// The ORCA metrics a cluster's load reports carry: its
/// `lrs_report_endpoint_metrics` (gRFC A85), as C++ reads it:
/// `cpu_utilization`, `mem_utilization`, `application_utilization`,
/// `named_metrics.*` and `named_metrics.<key>`; other names are ignored.
/// Nothing is propagated when the field is empty.
///
/// With `GRPC_EXPERIMENTAL_XDS_ORCA_LRS_PROPAGATION=false` the field isn't
/// read and every named metric is reported under its own name, as before
/// A85 (gRFC A64).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct MetricPropagation {
    cpu: bool,
    mem: bool,
    application: bool,
    named_all: bool,
    named: BTreeSet<String>,
    legacy: bool,
}

impl MetricPropagation {
    /// Whether `cpu_utilization` is reported.
    pub fn cpu_utilization(&self) -> bool {
        self.cpu
    }

    /// Whether `mem_utilization` is reported.
    pub fn mem_utilization(&self) -> bool {
        self.mem
    }

    /// Whether `application_utilization` is reported.
    pub fn application_utilization(&self) -> bool {
        self.application
    }

    /// The name load reports give ORCA's named metric `key`
    /// (`named_metrics.<key>`), or `None` when it isn't reported.
    pub fn named_metric(&self, key: &str) -> Option<String> {
        if self.legacy {
            return Some(key.to_owned());
        }
        (self.named_all || self.named.contains(key)).then(|| format!("named_metrics.{key}"))
    }

    /// A64's propagation, for the revert switch.
    pub(crate) fn legacy() -> Self {
        MetricPropagation {
            legacy: true,
            ..Default::default()
        }
    }

    pub(crate) fn parse(names: &[String]) -> Self {
        let mut p = MetricPropagation::default();
        for name in names {
            match name.as_str() {
                "cpu_utilization" => p.cpu = true,
                "mem_utilization" => p.mem = true,
                "application_utilization" => p.application = true,
                "named_metrics.*" => p.named_all = true,
                other => {
                    if let Some(key) = other.strip_prefix("named_metrics.") {
                        p.named.insert(key.to_owned());
                    }
                }
            }
        }
        p
    }

    /// The JSON form in `xds_cluster_impl_experimental`'s config.
    pub(crate) fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "cpuUtilization": self.cpu,
            "memUtilization": self.mem,
            "applicationUtilization": self.application,
            "namedMetricsAll": self.named_all,
            "namedMetrics": self.named,
            "legacy": self.legacy,
        })
    }

    /// Back from [`to_json`](Self::to_json); `None` when malformed.
    pub(crate) fn from_json(v: &serde_json::Value) -> Option<Self> {
        if !v.is_object() {
            return None;
        }
        let flag = |k: &str| v.get(k).map_or(Some(false), serde_json::Value::as_bool);
        let named = match v.get("namedMetrics") {
            None => BTreeSet::new(),
            Some(list) => list
                .as_array()?
                .iter()
                .map(|s| s.as_str().map(str::to_owned))
                .collect::<Option<_>>()?,
        };
        Some(MetricPropagation {
            cpu: flag("cpuUtilization")?,
            mem: flag("memUtilization")?,
            application: flag("applicationUtilization")?,
            named_all: flag("namedMetricsAll")?,
            named,
            legacy: flag("legacy")?,
        })
    }
}

/// How a cluster's endpoints are found.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClusterKind {
    /// From EDS.
    Eds {
        /// The EDS resource name, when it differs from the cluster's.
        service_name: Option<String>,
    },
    /// From DNS, for one host name.
    LogicalDns {
        /// The host name.
        host: String,
        /// The port.
        port: u16,
    },
    /// The union of other clusters, in priority order.
    Aggregate {
        /// The clusters. Never empty.
        clusters: Vec<String>,
    },
}

/// A load-balancing policy, as configured for a cluster.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum LbPolicy {
    /// Round robin.
    RoundRobin,
    /// Pick first.
    PickFirst {
        /// Whether the address list is shuffled.
        shuffle_address_list: bool,
    },
    /// Ring hash.
    RingHash {
        /// The smallest ring.
        min_ring_size: u64,
        /// The largest ring.
        max_ring_size: u64,
    },
    /// Least request.
    LeastRequest {
        /// How many endpoints are compared per pick. At least 2.
        choice_count: u32,
    },
    /// Weighted round robin from backend load reports.
    WeightedRoundRobin(WeightedRoundRobinConfig),
    /// Locality weights first, then the child policy within a locality.
    WrrLocality(Box<LbPolicy>),
}

/// The settings of [`LbPolicy::WeightedRoundRobin`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct WeightedRoundRobinConfig {
    /// Whether loads come from out-of-band reports.
    pub enable_oob_load_report: bool,
    /// How often out-of-band reports are asked for.
    pub oob_reporting_period: Duration,
    /// How long a new weight is ignored.
    pub blackout_period: Duration,
    /// How long a weight lasts without a report.
    pub weight_expiration_period: Duration,
    /// How often weights are recomputed.
    pub weight_update_period: Duration,
    /// The penalty for errors per query.
    pub error_utilization_penalty: f32,
    /// The load report metrics whose largest is an endpoint's utilization
    /// (gRFC A114), as `mem_utilization` or `named_metrics.foo`; empty for
    /// the default. Used only with `GRPC_EXPERIMENTAL_WRR_CUSTOM_METRICS`.
    pub metric_names_for_computing_utilization: Vec<String>,
}

/// Outlier detection settings ([gRFC A50]). Percentages are 0–100.
///
/// [gRFC A50]: https://github.com/grpc/proposal/blob/master/A50-xds-outlier-detection.md
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OutlierDetection {
    /// How often ejection runs.
    pub interval: Duration,
    /// The base ejection time.
    pub base_ejection_time: Duration,
    /// The longest ejection.
    pub max_ejection_time: Duration,
    /// The most endpoints ejected at once.
    pub max_ejection_percent: u32,
    /// Ejection by success rate, when enabled.
    pub success_rate: Option<SuccessRateEjection>,
    /// Ejection by failure percentage, when enabled.
    pub failure_percentage: Option<FailurePercentageEjection>,
}

/// Success-rate ejection settings.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SuccessRateEjection {
    /// The deviation factor, in thousandths.
    pub stdev_factor: u32,
    /// The chance an outlier is ejected.
    pub enforcement_percentage: u32,
    /// Endpoints needed with enough calls.
    pub minimum_hosts: u32,
    /// Calls needed per endpoint.
    pub request_volume: u32,
}

/// Failure-percentage ejection settings.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FailurePercentageEjection {
    /// The failure percentage that ejects.
    pub threshold: u32,
    /// The chance an outlier is ejected.
    pub enforcement_percentage: u32,
    /// Endpoints needed with enough calls.
    pub minimum_hosts: u32,
    /// Calls needed per endpoint.
    pub request_volume: u32,
}

/// TLS to a cluster's endpoints ([gRFC A29]).
///
/// [gRFC A29]: https://github.com/grpc/proposal/blob/master/A29-xds-tls-security.md
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct UpstreamTls {
    /// Where the trusted roots come from.
    pub roots: RootCerts,
    /// The client certificate, for mutual TLS.
    pub identity: Option<CertificateProviderInstance>,
    /// The server's certificate must have a SAN that matches one of these;
    /// empty means any.
    pub san_matchers: Vec<StringMatcher>,
    /// The SNI to send, if not empty ([gRFC A101]); at most 255 characters.
    ///
    /// [gRFC A101]: https://github.com/grpc/proposal/blob/master/A101-SNI-setting-and-SNI-SAN-validation.md
    pub sni: String,
    /// Sends the endpoint's hostname (from EDS, or the LOGICAL_DNS name),
    /// without its port, as SNI when it has one, before [`sni`](Self::sni)
    /// ([gRFC A101]).
    ///
    /// [gRFC A101]: https://github.com/grpc/proposal/blob/master/A101-SNI-setting-and-SNI-SAN-validation.md
    pub auto_host_sni: bool,
    /// Checks the server's certificate for a DNS SAN matching the SNI sent,
    /// instead of [`san_matchers`](Self::san_matchers), when an SNI was sent
    /// ([gRFC A101]).
    ///
    /// [gRFC A101]: https://github.com/grpc/proposal/blob/master/A101-SNI-setting-and-SNI-SAN-validation.md
    pub auto_sni_san_validation: bool,
}

/// Where trusted root certificates come from.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RootCerts {
    /// A certificate provider instance of the bootstrap.
    Provider(CertificateProviderInstance),
    /// The system's roots.
    System,
}

/// A certificate provider instance and certificate name.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CertificateProviderInstance {
    /// The instance, as named in the bootstrap's `certificate_providers`.
    pub instance_name: String,
    /// The certificate within it.
    pub certificate_name: String,
}

pub(crate) fn decode(bytes: &[u8], ctx: &DecodeContext) -> VResult<(String, VResult<Cluster>)> {
    let c: cluster_pb::Cluster = decode_msg(bytes, "Cluster")?;
    let name = c.name.clone();
    Ok((name, validate(c, ctx)))
}

mod lb_policy;
mod outlier;
mod tls;
mod validate;

use lb_policy::*;
use outlier::*;
use tls::*;
use validate::*;

#[cfg(test)]
pub(crate) mod tests;

#[cfg(test)]
mod override_host_tests;

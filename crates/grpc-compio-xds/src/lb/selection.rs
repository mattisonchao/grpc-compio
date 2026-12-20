/// The cluster manager child a call's route chose: `cluster:<name>` or
/// `cluster_specifier_plugin:<name>`. The xDS config selector puts it in
/// the call's request extensions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterSelection(pub std::sync::Arc<str>);

/// The call's route asks for authority rewriting (`auto_host_rewrite`, gRFC
/// A81): `xds_cluster_impl_experimental` names each attempt's `:authority`
/// after the hostname of the endpoint it picks, when it has one. The xDS
/// config selector puts it in the call's request extensions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoHostRewrite;

use super::*;
use crate::resource::{DecodeContext, ResourceType};
use crate::server::listener::{ServerFilterConfig, ServerListener};

#[test]
fn server_listeners_validate() {
    let s = Scenario::from_json(
        r#"{
          "server_listeners": [
            {"address": "0.0.0.0:9001",
             "routes": [{"prefix": "/", "non_forwarding": true}],
             "rbac": {"action": "DENY", "paths": ["/grpc.testing.TestService/UnaryCall"]},
             "tls": {"identity": "certs", "roots": "certs", "require_client_certificate": true}},
            {"address": "0.0.0.0:9002", "route_config": "server-rc"}
          ],
          "route_configs": [{"name": "server-rc", "virtual_hosts": [{"routes": [
            {"prefix": "/", "non_forwarding": true}]}]}],
          "clusters": [{"name": "c", "tls": {"roots": "certs", "san": ["spiffe://x"]}}]
        }"#,
    )
    .unwrap();
    let ctx = DecodeContext {
        certificate_providers: ["certs".to_owned()].into(),
        trusted_xds_server: false,
        ..Default::default()
    };
    let mut servers = Vec::new();
    for (ty, name, any) in &s.resources {
        let (decoded, r) = ty.decode(any, &ctx).unwrap();
        assert_eq!(&decoded, name);
        let r = r.unwrap_or_else(|e| panic!("{ty} {name}: {e}"));
        if let Some(l) = r.downcast_ref::<ServerListener>() {
            servers.push(l.clone());
        }
        if *ty == ResourceType::Cluster {
            let c = r
                .downcast_ref::<crate::resource::cluster::Cluster>()
                .unwrap();
            assert!(c.upstream_tls.is_some());
        }
    }
    assert_eq!(servers.len(), 2);
    assert_eq!(
        servers[0].name,
        "grpc/server?xds.resource.listening_address=0.0.0.0:9001"
    );
    let chain = servers[0].default_filter_chain.as_ref().unwrap();
    assert!(chain.tls.as_ref().unwrap().require_client_certificate);
    assert!(matches!(
        chain.http.http_filters[0].config,
        ServerFilterConfig::Rbac(_)
    ));
}

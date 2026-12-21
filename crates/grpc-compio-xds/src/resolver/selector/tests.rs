use super::*;

/// The composite filter's matcher sees `:path` as the call's path, and a
/// repeated header as its values joined by `,`; a missing header is none.
#[test]
fn header_values_as_the_composite_matcher_sees_them() {
    let mut md = MetadataMap::new();
    md.append("x-a", "1".parse().unwrap());
    md.append("x-a", "2".parse().unwrap());
    md.insert("x-b", "3".parse().unwrap());
    assert_eq!(
        header_value(&md, "/p.S/M", ":path").as_deref(),
        Some("/p.S/M")
    );
    assert_eq!(header_value(&md, "/p.S/M", "x-a").as_deref(), Some("1,2"));
    assert_eq!(header_value(&md, "/p.S/M", "x-b").as_deref(), Some("3"));
    assert_eq!(header_value(&md, "/p.S/M", "x-c"), None);
}

/// gRFC A83: the GCP authentication filter fails a call routed to a
/// cluster that isn't available or isn't in the config, and adds
/// nothing to a call routed to a cluster specifier plugin.
#[cfg(feature = "gcp-authn")]
#[test]
fn gcp_authn_needs_an_available_cluster() {
    use crate::config::XdsConfig;
    use crate::config::dependencies::tests as deps;
    use crate::resource::composite::Side;
    use crate::resource::experiments::Experiments;
    use crate::resource::filter::nested;
    use crate::resource::listener::{HttpFilter, RouteSource};
    use crate::resource::route::ClusterTarget;

    let gcp = nested(
        "gcp",
        "envoy.extensions.filters.http.gcp_authn.v3.GcpAuthnFilterConfig",
        Some(&[]),
        Side::Client,
        1,
        &Experiments::all(),
    )
    .unwrap();
    let mut l = (*deps::listener("l", RouteSource::Rds("rc".into()))).clone();
    l.http_connection_manager.http_filters.insert(
        0,
        HttpFilter {
            name: "gcp".into(),
            config: gcp,
        },
    );
    let rc = deps::route_config(
        "rc",
        vec![(
            &["*"],
            vec![
                deps::prefix_route("/rls/", deps::forward(ClusterTarget::Plugin("rls".into()))),
                deps::prefix_route(
                    "/missing/",
                    deps::forward(ClusterTarget::Cluster("missing".into())),
                ),
                deps::prefix_route("/", deps::forward(ClusterTarget::Cluster("bad".into()))),
            ],
        )],
    );
    let sel = XdsConfigSelector::new(
        RouteTable::new(Rc::new(XdsConfig {
            listener: Rc::new(l),
            route_config: rc,
            virtual_host: 0,
            clusters: [("bad".to_owned(), Err("NACKed".to_owned()))].into(),
            dynamic_clusters: Default::default(),
        })),
        0,
    );
    let md = MetadataMap::new();
    // To the unavailable cluster: the hold and the failing filter.
    assert_eq!(sel.select("/x/M", &md).unwrap().filters.len(), 2);
    // To a cluster the config lacks: the same.
    assert_eq!(sel.select("/missing/M", &md).unwrap().filters.len(), 2);
    // To a plugin: the hold only.
    assert_eq!(sel.select("/rls/M", &md).unwrap().filters.len(), 1);
}

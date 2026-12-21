//! Composite filter configs (gRFC A103), through the filter registry.

use std::collections::HashMap;

use super::*;
use crate::pb::envoy::extensions::filters::common::matcher::action::v3::SkipFilter;
use crate::pb::envoy::r#type::matcher::v3::HttpRequestHeaderMatchInput;
use crate::pb::envoy::r#type::v3::FractionalPercent;
use crate::pb::xds::r#type::matcher::v3 as xds_pb;
use crate::resource::filter::{FAULT_TYPE, ROUTER_TYPE, nested};
use crate::resource::testutil::any;
use xds_pb::matcher::MatcherList;
use xds_pb::matcher::matcher_list::predicate::{MatchType, SinglePredicate};
use xds_pb::matcher::matcher_list::{FieldMatcher, Predicate};
use xds_pb::matcher::{MatcherType, OnMatch};

pub(crate) fn xtec(any: prost_types::Any) -> TypedExtensionConfig {
    TypedExtensionConfig {
        name: "action".into(),
        typed_config: Some(any),
    }
}

pub(crate) fn etec(name: &str, any: prost_types::Any) -> core_pb::TypedExtensionConfig {
    core_pb::TypedExtensionConfig {
        name: name.into(),
        typed_config: Some(any),
    }
}

pub(crate) fn fault_abort() -> prost_types::Any {
    crate::resource::filter::tests::fault_any(&crate::resource::filter::tests::abort_all(14))
}

pub(crate) fn rbac_deny_all() -> prost_types::Any {
    use crate::pb::envoy::extensions::filters::http::rbac::v3 as rbac_filter_pb;
    any(
        crate::server::rbac::RBAC_TYPE,
        &rbac_filter_pb::Rbac {
            rules: Some(crate::pb::envoy::config::rbac::v3::Rbac::default()),
            ..Default::default()
        },
    )
}

pub(crate) fn execute(filters: Vec<core_pb::TypedExtensionConfig>, sample: Option<u32>) -> OnMatch {
    let mut action = composite_pb::ExecuteFilterAction {
        sample_percent: sample.map(|n| core_pb::RuntimeFractionalPercent {
            default_value: Some(FractionalPercent {
                numerator: n,
                denominator: 0,
            }),
            runtime_key: "ignored".into(),
        }),
        ..Default::default()
    };
    if filters.len() == 1 {
        action.typed_config = filters.into_iter().next();
    } else {
        action.filter_chain = Some(composite_pb::FilterChainConfiguration {
            typed_config: filters,
        });
    }
    on_action(any(EXECUTE_TYPE, &action))
}

pub(crate) fn on_action(any: prost_types::Any) -> OnMatch {
    OnMatch {
        on_match: Some(xds_pb::matcher::on_match::OnMatch::Action(xtec(any))),
        keep_matching: false,
    }
}

pub(crate) fn skip() -> OnMatch {
    on_action(any(SKIP_TYPE, &SkipFilter::default()))
}

/// Header `x-mode` equal to `value`.
pub(crate) fn when(value: &str) -> Predicate {
    Predicate {
        match_type: Some(MatchType::SinglePredicate(SinglePredicate {
            input: Some(xtec(any(
                "envoy.type.matcher.v3.HttpRequestHeaderMatchInput",
                &HttpRequestHeaderMatchInput {
                    header_name: "x-mode".into(),
                },
            ))),
            matcher: Some(
                xds_pb::matcher::matcher_list::predicate::single_predicate::Matcher::ValueMatch(
                    xds_pb::StringMatcher {
                        match_pattern: Some(xds_pb::string_matcher::MatchPattern::Exact(
                            value.into(),
                        )),
                        ignore_case: false,
                    },
                ),
            ),
        })),
    }
}

pub(crate) fn matcher(entries: Vec<(&str, OnMatch)>) -> xds_pb::Matcher {
    xds_pb::Matcher {
        matcher_type: Some(MatcherType::MatcherList(MatcherList {
            matchers: entries
                .into_iter()
                .map(|(v, o)| FieldMatcher {
                    predicate: Some(when(v)),
                    on_match: Some(o),
                })
                .collect(),
        })),
        on_no_match: None,
    }
}

pub(crate) fn extension(m: Option<xds_pb::Matcher>) -> matching_pb::ExtensionWithMatcher {
    matching_pb::ExtensionWithMatcher {
        xds_matcher: m,
        extension_config: Some(etec(
            "composite",
            any(COMPOSITE_TYPE, &composite_pb::Composite::default()),
        )),
        ..Default::default()
    }
}

fn parse(m: Option<xds_pb::Matcher>, side: Side) -> VResult<CompositeConfig> {
    top_level(
        Some(&extension(m).encode_to_vec()),
        side,
        1,
        &Experiments::all(),
        &nested,
    )
}

fn choose<'a>(c: &'a CompositeConfig, mode: Option<&str>, roll: u64) -> Chosen<'a> {
    let headers: HashMap<&str, String> =
        mode.map(|m| ("x-mode", m.to_owned())).into_iter().collect();
    c.choose(&|name| headers.get(name).cloned(), &mut || roll)
}

#[test]
fn the_matcher_picks_the_filters() {
    let config = parse(
        Some(matcher(vec![
            ("abort", execute(vec![etec("f", fault_abort())], None)),
            (
                "both",
                execute(
                    vec![etec("f1", fault_abort()), etec("f2", fault_abort())],
                    None,
                ),
            ),
            ("sampled", execute(vec![etec("f", fault_abort())], Some(25))),
            ("skip", skip()),
        ])),
        Side::Client,
    )
    .unwrap();
    let names = |chosen: Chosen<'_>| match chosen {
        Chosen::Run(filters) => filters.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>(),
        other => panic!("{other:?}"),
    };
    assert_eq!(names(choose(&config, Some("abort"), 0)), ["f"]);
    assert!(matches!(
        &choose(&config, Some("abort"), 0),
        Chosen::Run([(_, HttpFilterConfig::Fault(_))])
    ));
    assert_eq!(names(choose(&config, Some("both"), 0)), ["f1", "f2"]);
    assert_eq!(choose(&config, Some("skip"), 0), Chosen::Skip);
    assert_eq!(choose(&config, Some("nothing"), 0), Chosen::NoMatch);
    assert_eq!(choose(&config, None, 0), Chosen::NoMatch);
    // 25%: rolls below 250000 per million run the filters.
    assert_eq!(names(choose(&config, Some("sampled"), 249_999)), ["f"]);
    assert_eq!(choose(&config, Some("sampled"), 250_000), Chosen::Skip);
    // No matcher: nothing to do.
    assert_eq!(
        choose(&parse(None, Side::Client).unwrap(), None, 0),
        Chosen::Skip
    );
}

#[test]
fn nested_filters_must_suit_the_side() {
    let fault = || {
        Some(matcher(vec![(
            "a",
            execute(vec![etec("f", fault_abort())], None),
        )]))
    };
    let rbac = || {
        Some(matcher(vec![(
            "a",
            execute(vec![etec("r", rbac_deny_all())], None),
        )]))
    };
    parse(fault(), Side::Client).unwrap();
    parse(rbac(), Side::Server).unwrap();
    parse(fault(), Side::Either).unwrap();
    parse(rbac(), Side::Either).unwrap();
    let error = parse(fault(), Side::Server).unwrap_err().to_string();
    assert!(error.contains("not supported on servers"), "{error}");
    let error = parse(rbac(), Side::Client).unwrap_err().to_string();
    assert!(error.contains("not supported on clients"), "{error}");
}

#[test]
fn composites_nest_eight_deep() {
    let mut inner = extension(Some(matcher(vec![(
        "a",
        execute(vec![etec("f", fault_abort())], None),
    )])));
    // A composite inside a composite, `levels` deep in all.
    let mut nest = |levels: usize| {
        for _ in 1..levels {
            inner = extension(Some(matcher(vec![(
                "a",
                execute(
                    vec![etec("c", any(EXTENSION_WITH_MATCHER_TYPE, &inner))],
                    None,
                ),
            )])));
        }
        top_level(
            Some(&inner.encode_to_vec()),
            Side::Client,
            1,
            &Experiments::all(),
            &nested,
        )
    };
    let eight = nest(MAX_DEPTH);
    assert!(eight.is_ok(), "{eight:?}");
    let error = nest(2).unwrap_err().to_string();
    assert!(error.contains("nest more than 8 deep"), "{error}");
}

#[test]
fn invalid_composites() {
    let refused = |m: xds_pb::Matcher| parse(Some(m), Side::Client).unwrap_err().to_string();
    let only_dynamic = composite_pb::ExecuteFilterAction {
        dynamic_config: Some(Default::default()),
        ..Default::default()
    };
    let empty_chain = composite_pb::ExecuteFilterAction {
        filter_chain: Some(Default::default()),
        ..Default::default()
    };
    let no_default = composite_pb::ExecuteFilterAction {
        typed_config: Some(etec("f", fault_abort())),
        sample_percent: Some(core_pb::RuntimeFractionalPercent::default()),
        ..Default::default()
    };
    let no_config = composite_pb::ExecuteFilterAction {
        typed_config: Some(core_pb::TypedExtensionConfig {
            name: "f".into(),
            typed_config: None,
        }),
        ..Default::default()
    };
    let router = etec(
        "router",
        any(
            ROUTER_TYPE,
            &crate::pb::envoy::extensions::filters::http::router::v3::Router::default(),
        ),
    );
    let cases = [
        (
            on_action(any(EXECUTE_TYPE, &only_dynamic)),
            "neither typed_config nor filter_chain",
        ),
        (
            on_action(any(EXECUTE_TYPE, &empty_chain)),
            "filter_chain is empty",
        ),
        (
            on_action(any(EXECUTE_TYPE, &no_default)),
            "default_value is missing",
        ),
        (on_action(any(EXECUTE_TYPE, &no_config)), "no typed_config"),
        (
            execute(vec![router], None),
            "a terminal filter can't be nested",
        ),
        (
            execute(
                vec![etec("x", any("other.Filter", &SkipFilter::default()))],
                None,
            ),
            "unsupported filter type",
        ),
        (
            on_action(any("other.Action", &SkipFilter::default())),
            "unsupported action other.Action",
        ),
        (
            on_action(prost_types::Any {
                type_url: format!("type.googleapis.com/{EXECUTE_TYPE}"),
                value: vec![0xff],
            }),
            "cannot decode ExecuteFilterAction",
        ),
    ];
    for (on_match, message) in cases {
        let error = refused(matcher(vec![("a", on_match)]));
        assert!(error.contains(message), "{error} should say {message}");
    }
    // An action without its config.
    let bare = OnMatch {
        on_match: Some(xds_pb::matcher::on_match::OnMatch::Action(
            TypedExtensionConfig::default(),
        )),
        keep_matching: false,
    };
    assert!(refused(matcher(vec![("a", bare)])).contains("no typed_config"));

    // The extension must be the composite filter.
    let mut other = extension(None);
    other.extension_config = Some(etec("x", any(FAULT_TYPE, &SkipFilter::default())));
    let error = top_level(
        Some(&other.encode_to_vec()),
        Side::Client,
        1,
        &Experiments::all(),
        &nested,
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("only the composite filter"),
        "{error}"
    );
    other.extension_config = None;
    let error = top_level(
        Some(&other.encode_to_vec()),
        Side::Client,
        1,
        &Experiments::all(),
        &nested,
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("extension_config: missing"),
        "{error}"
    );
    for bytes in [None, Some(&[0xff][..])] {
        assert!(top_level(bytes, Side::Client, 1, &Experiments::all(), &nested).is_err());
        assert!(per_route(bytes, &Experiments::all(), &nested).is_err());
    }
}

#[test]
fn per_route_overrides_replace_the_matcher() {
    let per_route_config = matching_pb::ExtensionWithMatcherPerRoute {
        xds_matcher: Some(matcher(vec![("x", skip())])),
    };
    let config = per_route(
        Some(&per_route_config.encode_to_vec()),
        &Experiments::all(),
        &nested,
    )
    .unwrap();
    assert_eq!(choose(&config, Some("x"), 0), Chosen::Skip);
    assert_eq!(choose(&config, Some("y"), 0), Chosen::NoMatch);

    // An override whose matcher is invalid is refused under `xds_matcher`.
    let bogus = on_action(prost_types::Any {
        type_url: "type.googleapis.com/test.Bogus".into(),
        value: Vec::new(),
    });
    let invalid = matching_pb::ExtensionWithMatcherPerRoute {
        xds_matcher: Some(matcher(vec![("x", bogus)])),
    };
    let error = per_route(Some(&invalid.encode_to_vec()), &Experiments::all(), &nested)
        .unwrap_err()
        .to_string();
    assert!(error.starts_with("xds_matcher"), "{error}");
}

/// Without GRPC_EXPERIMENTAL_XDS_COMPOSITE_FILTER the composite filter and
/// its override aren't registered, as in C++: a listener's is an unknown
/// filter (skipped if optional, NACKed otherwise) and a route's an unknown
/// override.
#[test]
fn the_composite_filter_needs_its_guard() {
    use crate::resource::filter::{overrides, top_level as filter};
    let off = Experiments::default();
    let bytes = extension(None).encode_to_vec();
    assert!(
        filter(EXTENSION_WITH_MATCHER_TYPE, Some(&bytes), &off)
            .unwrap()
            .is_none()
    );
    assert!(
        filter(
            EXTENSION_WITH_MATCHER_TYPE,
            Some(&bytes),
            &Experiments::all()
        )
        .unwrap()
        .is_some()
    );
    let per_route = any(
        EXTENSION_WITH_MATCHER_PER_ROUTE_TYPE,
        &matching_pb::ExtensionWithMatcherPerRoute { xds_matcher: None },
    );
    let map = std::collections::HashMap::from([("c".to_owned(), per_route)]);
    let error = overrides(&map, &off).unwrap_err().to_string();
    assert!(error.contains("unsupported override"), "{error}");
    assert!(overrides(&map, &Experiments::all()).is_ok());
}

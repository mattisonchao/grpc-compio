use std::collections::HashMap;

use super::*;
use crate::pb::envoy::r#type::matcher::v3::HttpRequestHeaderMatchInput;
use crate::resource::testutil::any;
use xds_pb::matcher::MatcherList;
use xds_pb::matcher::matcher_list::predicate::{MatchType, PredicateList, SinglePredicate};
use xds_pb::matcher::matcher_list::{FieldMatcher, Predicate as PbPredicate};
use xds_pb::matcher::matcher_tree::{MatchMap, TreeType};
use xds_pb::matcher::{MatcherTree, MatcherType, OnMatch as PbOnMatch};

fn tec(any: prost_types::Any) -> TypedExtensionConfig {
    TypedExtensionConfig {
        name: "x".into(),
        typed_config: Some(any),
    }
}

fn header_input(name: &str) -> TypedExtensionConfig {
    tec(any(
        HEADER_INPUT_TYPE,
        &HttpRequestHeaderMatchInput {
            header_name: name.into(),
        },
    ))
}

/// An action that parses to `name`.
fn act(name: &str) -> PbOnMatch {
    PbOnMatch {
        on_match: Some(xds_pb::matcher::on_match::OnMatch::Action(tec(
            prost_types::Any {
                type_url: "type.googleapis.com/test.Action".into(),
                value: name.as_bytes().to_vec(),
            },
        ))),
        keep_matching: false,
    }
}

fn nested(m: xds_pb::Matcher) -> PbOnMatch {
    PbOnMatch {
        on_match: Some(xds_pb::matcher::on_match::OnMatch::Matcher(Box::new(m))),
        keep_matching: false,
    }
}

fn exact(s: &str) -> xds_pb::StringMatcher {
    xds_pb::StringMatcher {
        match_pattern: Some(xds_pb::string_matcher::MatchPattern::Exact(s.into())),
        ignore_case: false,
    }
}

fn single(header: &str, m: xds_pb::StringMatcher) -> PbPredicate {
    PbPredicate {
        match_type: Some(MatchType::SinglePredicate(SinglePredicate {
            input: Some(header_input(header)),
            matcher: Some(
                xds_pb::matcher::matcher_list::predicate::single_predicate::Matcher::ValueMatch(m),
            ),
        })),
    }
}

fn list(entries: Vec<(PbPredicate, PbOnMatch)>, no_match: Option<PbOnMatch>) -> xds_pb::Matcher {
    xds_pb::Matcher {
        matcher_type: Some(MatcherType::MatcherList(MatcherList {
            matchers: entries
                .into_iter()
                .map(|(p, o)| FieldMatcher {
                    predicate: Some(p),
                    on_match: Some(o),
                })
                .collect(),
        })),
        on_no_match: no_match.map(Box::new),
    }
}

fn tree(
    header: &str,
    prefix: bool,
    entries: Vec<(&str, PbOnMatch)>,
    no_match: Option<PbOnMatch>,
) -> xds_pb::Matcher {
    let map = MatchMap {
        map: entries
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect(),
    };
    xds_pb::Matcher {
        matcher_type: Some(MatcherType::MatcherTree(MatcherTree {
            input: Some(header_input(header)),
            tree_type: Some(if prefix {
                TreeType::PrefixMatchMap(map)
            } else {
                TreeType::ExactMatchMap(map)
            }),
        })),
        on_no_match: no_match.map(Box::new),
    }
}

fn parse(m: &xds_pb::Matcher) -> VResult<Matcher<String>> {
    Matcher::parse(m, &mut |a| {
        Ok(String::from_utf8(a.typed_config.as_ref().unwrap().value.clone()).unwrap())
    })
}

fn find(m: &Matcher<String>, headers: &[(&str, &str)]) -> Option<String> {
    let headers: HashMap<String, String> = headers
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    m.find(&|name| headers.get(name).cloned()).cloned()
}

fn refused(m: &xds_pb::Matcher) -> String {
    parse(m).unwrap_err().to_string()
}

#[test]
fn a_list_takes_the_first_predicate_that_matches() {
    let m = parse(&list(
        vec![
            (single("X-Team", exact("red")), act("red")),
            (
                PbPredicate {
                    match_type: Some(MatchType::OrMatcher(PredicateList {
                        predicate: vec![
                            single("x-team", exact("blue")),
                            single("x-vip", exact("1")),
                        ],
                    })),
                },
                act("blue-or-vip"),
            ),
            (
                PbPredicate {
                    match_type: Some(MatchType::AndMatcher(PredicateList {
                        predicate: vec![
                            single("x-a", exact("1")),
                            PbPredicate {
                                match_type: Some(MatchType::NotMatcher(Box::new(single(
                                    "x-b",
                                    exact("1"),
                                )))),
                            },
                        ],
                    })),
                },
                act("a-not-b"),
            ),
        ],
        Some(act("default")),
    ))
    .unwrap();
    assert_eq!(
        find(&m, &[("x-team", "red"), ("x-vip", "1")]).as_deref(),
        Some("red")
    );
    assert_eq!(
        find(&m, &[("x-team", "blue")]).as_deref(),
        Some("blue-or-vip")
    );
    assert_eq!(find(&m, &[("x-vip", "1")]).as_deref(), Some("blue-or-vip"));
    assert_eq!(find(&m, &[("x-a", "1")]).as_deref(), Some("a-not-b"));
    assert_eq!(
        find(&m, &[("x-a", "1"), ("x-b", "1")]).as_deref(),
        Some("default")
    );
    // An absent header matches no value.
    assert_eq!(find(&m, &[]).as_deref(), Some("default"));
}

#[test]
fn a_nested_matcher_without_a_match_lets_the_search_go_on() {
    let inner = list(vec![(single("x-b", exact("1")), act("inner"))], None);
    let m = parse(&list(
        vec![
            (single("x-a", exact("1")), nested(inner)),
            (single("x-a", exact("1")), act("second")),
        ],
        None,
    ))
    .unwrap();
    assert_eq!(
        find(&m, &[("x-a", "1"), ("x-b", "1")]).as_deref(),
        Some("inner")
    );
    assert_eq!(find(&m, &[("x-a", "1")]).as_deref(), Some("second"));
    // No match anywhere, and no on_no_match.
    assert_eq!(find(&m, &[]), None);
}

#[test]
fn exact_and_prefix_trees() {
    let m = parse(&tree(
        "x-env",
        false,
        vec![("prod", act("prod")), ("dev", act("dev"))],
        Some(act("other")),
    ))
    .unwrap();
    assert_eq!(find(&m, &[("x-env", "prod")]).as_deref(), Some("prod"));
    assert_eq!(find(&m, &[("x-env", "prod2")]).as_deref(), Some("other"));
    assert_eq!(find(&m, &[]).as_deref(), Some("other"));

    // The longest prefix first; a nested matcher without a match falls back
    // to shorter ones.
    let picky = list(vec![(single("x-b", exact("1")), act("long"))], None);
    let m = parse(&tree(
        ":path",
        true,
        vec![("/pkg.", act("short")), ("/pkg.Svc/", nested(picky))],
        None,
    ))
    .unwrap();
    assert_eq!(
        find(&m, &[(":path", "/pkg.Svc/M"), ("x-b", "1")]).as_deref(),
        Some("long")
    );
    assert_eq!(
        find(&m, &[(":path", "/pkg.Svc/M")]).as_deref(),
        Some("short")
    );
    assert_eq!(find(&m, &[(":path", "/other.Svc/M")]), None);
    assert_eq!(find(&m, &[]), None);

    // Only on_no_match.
    let m = parse(&xds_pb::Matcher {
        matcher_type: None,
        on_no_match: Some(Box::new(act("always"))),
    })
    .unwrap();
    assert_eq!(find(&m, &[]).as_deref(), Some("always"));
}

#[test]
fn string_matchers() {
    use xds_pb::string_matcher::MatchPattern as P;
    let matcher = |p: P, ignore_case: bool| xds_pb::StringMatcher {
        match_pattern: Some(p),
        ignore_case,
    };
    let regex = P::SafeRegex(xds_pb::RegexMatcher {
        regex: "v[0-9]+".into(),
        ..Default::default()
    });
    for (m, value, want) in [
        (matcher(P::Prefix("ab".into()), false), "abc", true),
        (matcher(P::Suffix("bc".into()), false), "abc", true),
        (matcher(P::Contains("b".into()), false), "abc", true),
        (matcher(P::Exact("ABC".into()), true), "abc", true),
        (matcher(P::Exact("ABC".into()), false), "abc", false),
        (matcher(regex.clone(), false), "v12", true),
        (matcher(regex, false), "v12x", false),
    ] {
        let m = parse(&list(vec![(single("h", m.clone()), act("yes"))], None)).unwrap();
        assert_eq!(find(&m, &[("h", value)]).is_some(), want, "{m:?} {value}");
    }
    for (m, message) in [
        (matcher(P::Prefix(String::new()), false), "empty prefix"),
        (matcher(P::Suffix(String::new()), false), "empty suffix"),
        (matcher(P::Contains(String::new()), false), "empty contains"),
        (
            matcher(P::Custom(Default::default()), false),
            "custom string matchers",
        ),
        (xds_pb::StringMatcher::default(), "no match_pattern"),
        (
            matcher(
                P::SafeRegex(xds_pb::RegexMatcher {
                    regex: "(".into(),
                    ..Default::default()
                }),
                false,
            ),
            "invalid regex",
        ),
    ] {
        let error = refused(&list(vec![(single("h", m), act("a"))], None));
        assert!(error.contains(message), "{error}");
    }
}

#[test]
fn unsupported_matchers_are_refused() {
    let cel_input = tec(prost_types::Any {
        type_url: "type.googleapis.com/xds.type.matcher.v3.HttpAttributesCelMatchInput".into(),
        value: Vec::new(),
    });
    let with_input = |input: Option<TypedExtensionConfig>| {
        list(
            vec![(
                PbPredicate {
                    match_type: Some(MatchType::SinglePredicate(SinglePredicate {
                        input,
                        matcher: Some(
                            xds_pb::matcher::matcher_list::predicate::single_predicate::Matcher::ValueMatch(exact("a")),
                        ),
                    })),
                },
                act("a"),
            )],
            None,
        )
    };
    let custom = |type_url: &str| {
        list(
            vec![(
                PbPredicate {
                    match_type: Some(MatchType::SinglePredicate(SinglePredicate {
                        input: Some(header_input("h")),
                        matcher: Some(
                            xds_pb::matcher::matcher_list::predicate::single_predicate::Matcher::CustomMatch(
                                tec(prost_types::Any {
                                    type_url: type_url.into(),
                                    value: Vec::new(),
                                }),
                            ),
                        ),
                    })),
                },
                act("a"),
            )],
            None,
        )
    };
    let mut keep = act("a");
    keep.keep_matching = true;
    let mut too_deep = list(vec![(single("h", exact("a")), act("a"))], None);
    for _ in 0..MAX_DEPTH {
        too_deep = list(vec![(single("h", exact("a")), nested(too_deep))], None);
    }
    let tree_custom = xds_pb::Matcher {
        matcher_type: Some(MatcherType::MatcherTree(MatcherTree {
            input: Some(header_input("h")),
            tree_type: Some(TreeType::CustomMatch(tec(prost_types::Any::default()))),
        })),
        on_no_match: None,
    };
    let tree_none = xds_pb::Matcher {
        matcher_type: Some(MatcherType::MatcherTree(MatcherTree {
            input: Some(header_input("h")),
            tree_type: None,
        })),
        on_no_match: None,
    };
    let bad_input = tec(prost_types::Any {
        type_url: format!("type.googleapis.com/{HEADER_INPUT_TYPE}"),
        value: vec![0xff],
    });
    let cases = [
        (with_input(Some(cel_input)), "CEL inputs are not supported"),
        (
            with_input(Some(tec(prost_types::Any {
                type_url: "type.googleapis.com/other.Input".into(),
                value: Vec::new(),
            }))),
            "unsupported input other.Input",
        ),
        (with_input(None), "no typed_config"),
        (
            with_input(Some(bad_input)),
            "cannot decode HttpRequestHeaderMatchInput",
        ),
        (
            with_input(Some(header_input("bad header"))),
            "invalid header name",
        ),
        (
            custom("type.googleapis.com/xds.type.matcher.v3.CelMatcher"),
            "CEL matchers are not supported",
        ),
        (
            custom("type.googleapis.com/other.Matcher"),
            "custom matchers are not supported",
        ),
        (
            list(vec![(single("h", exact("a")), keep)], None),
            "keep_matching is not supported",
        ),
        (too_deep, "nest more than"),
        (tree_custom, "custom_match is not supported"),
        (tree_none, "no tree_type"),
        (tree("h", false, vec![], None), "exact_match_map: empty"),
        (list(vec![], None), "no matchers"),
        (
            list(
                vec![(
                    PbPredicate {
                        match_type: Some(MatchType::OrMatcher(PredicateList {
                            predicate: vec![single("h", exact("a"))],
                        })),
                    },
                    act("a"),
                )],
                None,
            ),
            "fewer than two predicates",
        ),
        (
            list(vec![(PbPredicate { match_type: None }, act("a"))], None),
            "no match_type",
        ),
        (
            list(vec![(single("h", exact("a")), PbOnMatch::default())], None),
            "no matcher or action",
        ),
    ];
    for (m, message) in cases {
        let error = refused(&m);
        assert!(error.contains(message), "{error} should say {message}");
    }
    // A field matcher without its predicate or on_match.
    let mut m = list(vec![(single("h", exact("a")), act("a"))], None);
    if let Some(MatcherType::MatcherList(l)) = &mut m.matcher_type {
        l.matchers[0].predicate = None;
    }
    assert!(refused(&m).contains("no predicate"));
    if let Some(MatcherType::MatcherList(l)) = &mut m.matcher_type {
        l.matchers[0].predicate = Some(single("h", exact("a")));
        l.matchers[0].on_match = None;
    }
    assert!(refused(&m).contains("no on_match"));
    // A single predicate without a matcher.
    let m = list(
        vec![(
            PbPredicate {
                match_type: Some(MatchType::SinglePredicate(SinglePredicate {
                    input: Some(header_input("h")),
                    matcher: None,
                })),
            },
            act("a"),
        )],
        None,
    );
    assert!(refused(&m).contains("no matcher"));
}

/// An invalid matcher under a tree's entry or under `on_no_match` is
/// refused, naming where it is.
#[test]
fn invalid_nested_matchers_are_refused_where_they_are() {
    let empty = || nested(list(vec![], None));
    let error = refused(&tree("h", false, vec![("a", empty())], None));
    assert!(
        error.contains("matcher_tree.exact_match_map[\"a\"]") && error.contains("no matchers"),
        "{error}"
    );
    let error = refused(&tree("h", true, vec![("a", act("a"))], Some(empty())));
    assert!(
        error.contains("on_no_match") && error.contains("no matchers"),
        "{error}"
    );
}

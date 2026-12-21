use super::super::matcher::*;
use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;

/// A regex shows and returns its pattern as given, without the anchors.
#[test]
fn regex_pattern_and_debug() {
    let re = Regex::new("a+b").unwrap();
    assert_eq!(re.pattern(), "a+b");
    assert_eq!(format!("{re:?}"), "Regex(\"a+b\")");
}

/// Custom string matchers are rejected.
#[test]
fn rejects_custom_string_matchers() {
    let m = matcher_pb::StringMatcher {
        ignore_case: false,
        match_pattern: Some(matcher_pb::string_matcher::MatchPattern::Custom(
            Default::default(),
        )),
    };
    assert!(
        super::super::testutil::err_msg(StringMatcher::from_pb(&m))
            .contains("custom string matchers are not supported")
    );
}

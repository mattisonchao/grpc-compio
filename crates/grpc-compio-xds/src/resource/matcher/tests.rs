use super::*;
use matcher_pb::string_matcher::MatchPattern;
use route_pb::header_matcher::HeaderMatchSpecifier as S;

fn sm(p: MatchPattern, ignore_case: bool) -> VResult<StringMatcher> {
    StringMatcher::from_pb(&matcher_pb::StringMatcher {
        ignore_case,
        match_pattern: Some(p),
    })
}

fn re(s: &str) -> matcher_pb::RegexMatcher {
    matcher_pb::RegexMatcher {
        regex: s.into(),
        engine_type: None,
    }
}

#[test]
fn string_matchers() {
    let m = sm(MatchPattern::Exact("AbC".into()), true).unwrap();
    assert!(m.matches("abc"));
    let m = sm(MatchPattern::Exact("AbC".into()), false).unwrap();
    assert!(!m.matches("abc"));
    assert!(m.matches("AbC"));
    let m = sm(MatchPattern::Prefix("ab".into()), true).unwrap();
    assert!(m.matches("ABcd"));
    let m = sm(MatchPattern::Suffix("cd".into()), false).unwrap();
    assert!(m.matches("abcd") && !m.matches("abCD"));
    let m = sm(MatchPattern::Contains("bc".into()), false).unwrap();
    assert!(m.matches("abcd") && !m.matches("acbd"));
    let m = sm(MatchPattern::SafeRegex(re("a+b")), false).unwrap();
    assert!(m.matches("aab") && !m.matches("aabc") && !m.matches("xaab"));
    assert_eq!(m.pattern, StringMatch::Regex(Regex::new("a+b").unwrap()));

    assert!(sm(MatchPattern::Prefix(String::new()), false).is_err());
    assert!(sm(MatchPattern::SafeRegex(re("(")), false).is_err());
    assert!(StringMatcher::from_pb(&matcher_pb::StringMatcher::default()).is_err());
}

fn hm(spec: S, invert: bool) -> VResult<HeaderMatcher> {
    HeaderMatcher::from_pb(&route_pb::HeaderMatcher {
        name: "X-Key".into(),
        invert_match: invert,
        header_match_specifier: Some(spec),
        ..Default::default()
    })
}

#[test]
fn header_matchers() {
    let m = hm(S::ExactMatch("v".into()), false).unwrap();
    assert_eq!(m.name, "x-key");
    assert!(m.matches(Some("v")) && !m.matches(Some("w")) && !m.matches(None));
    let m = hm(S::ExactMatch("v".into()), true).unwrap();
    assert!(!m.matches(Some("v")) && m.matches(Some("w")) && !m.matches(None));
    let m = hm(S::PresentMatch(true), true).unwrap();
    assert!(m.matches(Some("")) && !m.matches(None));
    let m = hm(
        S::RangeMatch(crate::pb::envoy::r#type::v3::Int64Range { start: -2, end: 5 }),
        false,
    )
    .unwrap();
    assert!(m.matches(Some("-2")) && m.matches(Some("4")));
    assert!(!m.matches(Some("5")) && !m.matches(Some("x")));
    let m = hm(S::PresentMatch(true), false).unwrap();
    assert!(m.matches(Some("")) && !m.matches(None));
    let m = hm(S::PresentMatch(false), false).unwrap();
    assert!(!m.matches(Some("")) && m.matches(None));
    let m = hm(S::PrefixMatch("ab".into()), false).unwrap();
    assert!(m.matches(Some("abc")));
    let m = hm(S::SuffixMatch("bc".into()), false).unwrap();
    assert!(m.matches(Some("abc")));
    let m = hm(S::ContainsMatch("b".into()), false).unwrap();
    assert!(m.matches(Some("abc")));
    let m = hm(S::SafeRegexMatch(re("[0-9]+")), false).unwrap();
    assert!(m.matches(Some("123")) && !m.matches(Some("12a")));
    let m = hm(
        S::StringMatch(matcher_pb::StringMatcher {
            ignore_case: true,
            match_pattern: Some(MatchPattern::Exact("ABC".into())),
        }),
        false,
    )
    .unwrap();
    assert!(m.matches(Some("abc")));

    assert!(
        hm(
            S::RangeMatch(crate::pb::envoy::r#type::v3::Int64Range { start: 5, end: 1 }),
            false
        )
        .is_err()
    );
    assert!(hm(S::SuffixMatch(String::new()), false).is_err());
    assert!(hm(S::SafeRegexMatch(re("[")), false).is_err());
    assert!(
        HeaderMatcher::from_pb(&route_pb::HeaderMatcher {
            name: "a".into(),
            ..Default::default()
        })
        .is_err()
    );
    assert!(
        HeaderMatcher::from_pb(&route_pb::HeaderMatcher {
            header_match_specifier: Some(S::PresentMatch(true)),
            ..Default::default()
        })
        .is_err()
    );
}

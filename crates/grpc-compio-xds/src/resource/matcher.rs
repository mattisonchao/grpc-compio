//! String, regex and header matchers.

use std::fmt;

use super::{VResult, ValidationError, bail};
use crate::pb::envoy::config::route::v3 as route_pb;
use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;

/// A regular expression that must match the whole input (RE2 syntax).
#[derive(Clone)]
pub struct Regex {
    pattern: String,
    re: regex::Regex,
}

impl Regex {
    /// Compiles `pattern`, anchored at both ends.
    pub fn new(pattern: &str) -> Result<Self, ValidationError> {
        let re = regex::Regex::new(&format!("^(?:{pattern})$"))
            .map_err(|e| ValidationError::new(format!("invalid regex {pattern:?}: {e}")))?;
        Ok(Regex {
            pattern: pattern.to_owned(),
            re,
        })
    }

    /// The pattern as given.
    pub fn pattern(&self) -> &str {
        &self.pattern
    }

    /// Whether the whole of `s` matches.
    pub fn is_match(&self, s: &str) -> bool {
        self.re.is_match(s)
    }

    pub(crate) fn from_pb(m: &matcher_pb::RegexMatcher) -> VResult<Self> {
        Regex::new(&m.regex)
    }
}

impl fmt::Debug for Regex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Regex({:?})", self.pattern)
    }
}

impl PartialEq for Regex {
    fn eq(&self, other: &Self) -> bool {
        self.pattern == other.pattern
    }
}

impl Eq for Regex {}

/// How a [`StringMatcher`] compares.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum StringMatch {
    /// Equal to.
    Exact(String),
    /// Starts with.
    Prefix(String),
    /// Ends with.
    Suffix(String),
    /// Contains.
    Contains(String),
    /// Matches the regex. Never ignores case.
    Regex(Regex),
}

/// An `envoy.type.matcher.v3.StringMatcher`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StringMatcher {
    /// The comparison.
    pub pattern: StringMatch,
    /// Whether exact, prefix, suffix and contains ignore ASCII case.
    pub ignore_case: bool,
}

impl StringMatcher {
    /// Whether `s` matches.
    pub fn matches(&self, s: &str) -> bool {
        let fold = |x: &str| {
            if self.ignore_case {
                x.to_ascii_lowercase()
            } else {
                x.to_owned()
            }
        };
        match &self.pattern {
            StringMatch::Exact(p) => fold(s) == fold(p),
            StringMatch::Prefix(p) => fold(s).starts_with(&fold(p)),
            StringMatch::Suffix(p) => fold(s).ends_with(&fold(p)),
            StringMatch::Contains(p) => fold(s).contains(&fold(p)),
            StringMatch::Regex(r) => r.is_match(s),
        }
    }

    pub(crate) fn from_pb(m: &matcher_pb::StringMatcher) -> VResult<Self> {
        use matcher_pb::string_matcher::MatchPattern;
        let pattern = match &m.match_pattern {
            Some(MatchPattern::Exact(s)) => StringMatch::Exact(s.clone()),
            Some(MatchPattern::Prefix(s)) => StringMatch::Prefix(non_empty(s, "prefix")?),
            Some(MatchPattern::Suffix(s)) => StringMatch::Suffix(non_empty(s, "suffix")?),
            Some(MatchPattern::Contains(s)) => StringMatch::Contains(non_empty(s, "contains")?),
            Some(MatchPattern::SafeRegex(r)) => StringMatch::Regex(Regex::from_pb(r)?),
            Some(MatchPattern::Custom(_)) => bail!("custom string matchers are not supported"),
            None => bail!("StringMatcher has no match_pattern"),
        };
        Ok(StringMatcher {
            pattern,
            ignore_case: m.ignore_case,
        })
    }
}

fn non_empty(s: &str, what: &str) -> VResult<String> {
    if s.is_empty() {
        bail!("empty {what} match");
    }
    Ok(s.to_owned())
}

/// How a [`HeaderMatcher`] tests a header's value.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum HeaderMatch {
    /// Equal to.
    Exact(String),
    /// Matches the regex.
    Regex(Regex),
    /// An integer in `start..end`.
    Range {
        /// Inclusive.
        start: i64,
        /// Exclusive.
        end: i64,
    },
    /// The header is present (`true`) or absent (`false`).
    Present(bool),
    /// Starts with.
    Prefix(String),
    /// Ends with.
    Suffix(String),
    /// Contains.
    Contains(String),
    /// A full string matcher.
    String(StringMatcher),
}

/// A route's header matcher.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct HeaderMatcher {
    /// The header name, lower case.
    pub name: String,
    /// The test.
    pub matcher: HeaderMatch,
    /// Whether the result is inverted.
    pub invert: bool,
}

impl HeaderMatcher {
    /// Whether a request whose header `name` has `value` (several values
    /// joined with `,`; `None` when absent) matches.
    pub fn matches(&self, value: Option<&str>) -> bool {
        let hit = match (&self.matcher, value) {
            // `invert` does not apply to presence tests.
            (HeaderMatch::Present(want), v) => return v.is_some() == *want,
            // An absent header matches nothing, inverted or not.
            (_, None) => return false,
            (HeaderMatch::Exact(p), Some(v)) => v == p,
            (HeaderMatch::Regex(r), Some(v)) => r.is_match(v),
            (HeaderMatch::Range { start, end }, Some(v)) => v
                .parse::<i64>()
                .map(|n| *start <= n && n < *end)
                .unwrap_or(false),
            (HeaderMatch::Prefix(p), Some(v)) => v.starts_with(p.as_str()),
            (HeaderMatch::Suffix(p), Some(v)) => v.ends_with(p.as_str()),
            (HeaderMatch::Contains(p), Some(v)) => v.contains(p.as_str()),
            (HeaderMatch::String(m), Some(v)) => m.matches(v),
        };
        hit != self.invert
    }

    pub(crate) fn from_pb(h: &route_pb::HeaderMatcher) -> VResult<Self> {
        use route_pb::header_matcher::HeaderMatchSpecifier as S;
        let name = h.name.to_ascii_lowercase();
        if name.is_empty() {
            bail!("header matcher has no name");
        }
        let matcher = match &h.header_match_specifier {
            Some(S::ExactMatch(s)) => HeaderMatch::Exact(s.clone()),
            Some(S::SafeRegexMatch(r)) => HeaderMatch::Regex(Regex::from_pb(r)?),
            Some(S::RangeMatch(r)) => {
                if r.start > r.end {
                    bail!("header {name:?}: range start {} > end {}", r.start, r.end);
                }
                HeaderMatch::Range {
                    start: r.start,
                    end: r.end,
                }
            }
            Some(S::PresentMatch(p)) => HeaderMatch::Present(*p),
            Some(S::PrefixMatch(s)) => HeaderMatch::Prefix(non_empty(s, "prefix")?),
            Some(S::SuffixMatch(s)) => HeaderMatch::Suffix(non_empty(s, "suffix")?),
            Some(S::ContainsMatch(s)) => HeaderMatch::Contains(non_empty(s, "contains")?),
            Some(S::StringMatch(m)) => {
                HeaderMatch::String(StringMatcher::from_pb(m).map_err(|e| e.at(&name))?)
            }
            None => bail!("header {name:?}: no match specifier"),
        };
        Ok(HeaderMatcher {
            name,
            matcher,
            invert: h.invert_match,
        })
    }
}

#[cfg(test)]
mod tests {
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
}

//! The xDS unified matcher (`xds.type.matcher.v3.Matcher`, gRFC A106),
//! as far as the composite filter (gRFC A103) needs it: lists of
//! predicates and exact or prefix maps over request headers
//! (`HttpRequestHeaderMatchInput`), with string matchers. CEL inputs and
//! matchers, other inputs and custom matchers are refused, and so is
//! `keep_matching`.

use std::collections::BTreeMap;

use prost::Message;

use super::matcher::{Regex, StringMatch, StringMatcher};
use super::{VResult, ValidationError, bail, type_name};
use crate::pb::xds::core::v3::TypedExtensionConfig;
use crate::pb::xds::r#type::matcher::v3 as xds_pb;

/// The input of a request header's value.
const HEADER_INPUT_TYPE: &str = "envoy.type.matcher.v3.HttpRequestHeaderMatchInput";
/// The deepest a matcher may nest in another.
const MAX_DEPTH: usize = 16;

/// A matcher tree whose actions are `A`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Matcher<A> {
    kind: Kind<A>,
    on_no_match: Option<OnMatch<A>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Kind<A> {
    /// Only `on_no_match`.
    Empty,
    /// The first predicate that matches, in order.
    List(Vec<(Predicate, OnMatch<A>)>),
    /// The header's whole value, as a key.
    Exact {
        header: String,
        map: BTreeMap<String, OnMatch<A>>,
    },
    /// The longest key the header's value starts with, then shorter ones.
    Prefix {
        header: String,
        /// Longest key first.
        map: Vec<(String, OnMatch<A>)>,
    },
}

/// What a match leads to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OnMatch<A> {
    Action(A),
    Matcher(Box<Matcher<A>>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Predicate {
    /// The header's value (every value joined by `,`) matches.
    Header(String, StringMatcher),
    Or(Vec<Predicate>),
    And(Vec<Predicate>),
    Not(Box<Predicate>),
}

impl<A> Matcher<A> {
    /// Parses `m`, with `action` parsing each action.
    pub(crate) fn parse(
        m: &xds_pb::Matcher,
        action: &mut dyn FnMut(&TypedExtensionConfig) -> VResult<A>,
    ) -> VResult<Self> {
        Self::parse_at(m, action, 1)
    }

    fn parse_at(
        m: &xds_pb::Matcher,
        action: &mut dyn FnMut(&TypedExtensionConfig) -> VResult<A>,
        depth: usize,
    ) -> VResult<Self> {
        use xds_pb::matcher::MatcherType;
        use xds_pb::matcher::matcher_tree::TreeType;
        if depth > MAX_DEPTH {
            bail!("matchers nest more than {MAX_DEPTH} deep");
        }
        let kind = match &m.matcher_type {
            None => Kind::Empty,
            Some(MatcherType::MatcherList(list)) => {
                if list.matchers.is_empty() {
                    bail!("matcher_list: no matchers");
                }
                let mut out = Vec::with_capacity(list.matchers.len());
                for (i, f) in list.matchers.iter().enumerate() {
                    let at = |e: ValidationError| e.at(format!("matcher_list.matchers[{i}]"));
                    let predicate = match &f.predicate {
                        Some(p) => Predicate::parse(p).map_err(|e| at(e.at("predicate")))?,
                        None => return Err(at(ValidationError::new("no predicate"))),
                    };
                    let on_match = match &f.on_match {
                        Some(o) => {
                            OnMatch::parse(o, action, depth).map_err(|e| at(e.at("on_match")))?
                        }
                        None => return Err(at(ValidationError::new("no on_match"))),
                    };
                    out.push((predicate, on_match));
                }
                Kind::List(out)
            }
            Some(MatcherType::MatcherTree(tree)) => {
                let header = input(tree.input.as_ref()).map_err(|e| e.at("matcher_tree.input"))?;
                let mut parse_map = |map: &xds_pb::matcher::matcher_tree::MatchMap, what: &str| {
                    if map.map.is_empty() {
                        bail!("matcher_tree.{what}: empty");
                    }
                    let mut out = BTreeMap::new();
                    for (key, o) in &map.map {
                        let on_match = OnMatch::parse(o, action, depth)
                            .map_err(|e| e.at(format!("matcher_tree.{what}[{key:?}]")))?;
                        out.insert(key.clone(), on_match);
                    }
                    Ok(out)
                };
                match &tree.tree_type {
                    Some(TreeType::ExactMatchMap(map)) => Kind::Exact {
                        header,
                        map: parse_map(map, "exact_match_map")?,
                    },
                    Some(TreeType::PrefixMatchMap(map)) => {
                        let mut map: Vec<_> =
                            parse_map(map, "prefix_match_map")?.into_iter().collect();
                        map.sort_by_key(|entry| std::cmp::Reverse(entry.0.len()));
                        Kind::Prefix { header, map }
                    }
                    Some(TreeType::CustomMatch(_)) => {
                        bail!("matcher_tree: custom_match is not supported")
                    }
                    None => bail!("matcher_tree: no tree_type"),
                }
            }
        };
        let on_no_match = m
            .on_no_match
            .as_ref()
            .map(|o| OnMatch::parse(o, action, depth))
            .transpose()
            .map_err(|e| e.at("on_no_match"))?;
        Ok(Matcher { kind, on_no_match })
    }

    /// The action for a request whose headers `header` gives (every value
    /// of a header joined by `,`; `None` when absent). `None` when nothing
    /// matches. A nested matcher that matches nothing lets the search go
    /// on to the next candidate, then `on_no_match`.
    pub(crate) fn find(&self, header: &dyn Fn(&str) -> Option<String>) -> Option<&A> {
        let found = match &self.kind {
            Kind::Empty => None,
            Kind::List(list) => list
                .iter()
                .filter(|(p, _)| p.matches(header))
                .find_map(|(_, on_match)| on_match.find(header)),
            Kind::Exact { header: name, map } => {
                header(name).and_then(|value| map.get(&value)?.find(header))
            }
            Kind::Prefix { header: name, map } => header(name).and_then(|value| {
                map.iter()
                    .filter(|(key, _)| value.starts_with(key.as_str()))
                    .find_map(|(_, on_match)| on_match.find(header))
            }),
        };
        found.or_else(|| self.on_no_match.as_ref()?.find(header))
    }
}

impl<A> OnMatch<A> {
    fn parse(
        o: &xds_pb::matcher::OnMatch,
        action: &mut dyn FnMut(&TypedExtensionConfig) -> VResult<A>,
        depth: usize,
    ) -> VResult<Self> {
        use xds_pb::matcher::on_match::OnMatch as Kind;
        if o.keep_matching {
            bail!("keep_matching is not supported");
        }
        match &o.on_match {
            Some(Kind::Action(a)) => Ok(OnMatch::Action(action(a).map_err(|e| e.at("action"))?)),
            Some(Kind::Matcher(m)) => Ok(OnMatch::Matcher(Box::new(
                Matcher::parse_at(m, action, depth + 1).map_err(|e| e.at("matcher"))?,
            ))),
            None => bail!("no matcher or action"),
        }
    }

    fn find(&self, header: &dyn Fn(&str) -> Option<String>) -> Option<&A> {
        match self {
            OnMatch::Action(a) => Some(a),
            OnMatch::Matcher(m) => m.find(header),
        }
    }
}

impl Predicate {
    fn parse(p: &xds_pb::matcher::matcher_list::Predicate) -> VResult<Self> {
        use xds_pb::matcher::matcher_list::predicate::MatchType;
        use xds_pb::matcher::matcher_list::predicate::single_predicate::Matcher as Single;
        let list = |l: &xds_pb::matcher::matcher_list::predicate::PredicateList, what: &str| {
            if l.predicate.len() < 2 {
                bail!("{what}: fewer than two predicates");
            }
            l.predicate
                .iter()
                .enumerate()
                .map(|(i, p)| Predicate::parse(p).map_err(|e| e.at(format!("{what}[{i}]"))))
                .collect::<VResult<Vec<_>>>()
        };
        Ok(match &p.match_type {
            Some(MatchType::SinglePredicate(s)) => {
                let header = input(s.input.as_ref()).map_err(|e| e.at("single_predicate.input"))?;
                let matcher = match &s.matcher {
                    Some(Single::ValueMatch(m)) => {
                        string_matcher(m).map_err(|e| e.at("single_predicate.value_match"))?
                    }
                    Some(Single::CustomMatch(c)) => {
                        let what = c.typed_config.as_ref().map(|a| type_name(&a.type_url));
                        if what.is_some_and(|t| t.contains("Cel")) {
                            bail!("single_predicate.custom_match: CEL matchers are not supported");
                        }
                        bail!("single_predicate.custom_match: custom matchers are not supported");
                    }
                    None => bail!("single_predicate: no matcher"),
                };
                Predicate::Header(header, matcher)
            }
            Some(MatchType::OrMatcher(l)) => Predicate::Or(list(l, "or_matcher")?),
            Some(MatchType::AndMatcher(l)) => Predicate::And(list(l, "and_matcher")?),
            Some(MatchType::NotMatcher(p)) => Predicate::Not(Box::new(
                Predicate::parse(p).map_err(|e| e.at("not_matcher"))?,
            )),
            None => bail!("no match_type"),
        })
    }

    fn matches(&self, header: &dyn Fn(&str) -> Option<String>) -> bool {
        match self {
            Predicate::Header(name, m) => header(name).is_some_and(|v| m.matches(&v)),
            Predicate::Or(ps) => ps.iter().any(|p| p.matches(header)),
            Predicate::And(ps) => ps.iter().all(|p| p.matches(header)),
            Predicate::Not(p) => !p.matches(header),
        }
    }
}

/// The header an input reads: only `HttpRequestHeaderMatchInput`.
fn input(input: Option<&TypedExtensionConfig>) -> VResult<String> {
    use crate::pb::envoy::r#type::matcher::v3::HttpRequestHeaderMatchInput;
    let Some(any) = input.and_then(|i| i.typed_config.as_ref()) else {
        bail!("no typed_config");
    };
    match type_name(&any.type_url) {
        HEADER_INPUT_TYPE => {
            let input = HttpRequestHeaderMatchInput::decode(&*any.value).map_err(|e| {
                ValidationError::new(format!("cannot decode HttpRequestHeaderMatchInput: {e}"))
            })?;
            let name = input.header_name.to_ascii_lowercase();
            if http::HeaderName::from_bytes(name.as_bytes()).is_err() && !name.starts_with(':') {
                bail!("invalid header name {:?}", input.header_name);
            }
            Ok(name)
        }
        other if other.contains("Cel") => bail!("CEL inputs are not supported ({other})"),
        other => bail!("unsupported input {other}"),
    }
}

/// An `xds.type.matcher.v3.StringMatcher`.
fn string_matcher(m: &xds_pb::StringMatcher) -> VResult<StringMatcher> {
    use xds_pb::string_matcher::MatchPattern;
    let non_empty = |s: &str, what: &str| {
        if s.is_empty() {
            bail!("empty {what} match");
        }
        Ok(s.to_owned())
    };
    let pattern = match &m.match_pattern {
        Some(MatchPattern::Exact(s)) => StringMatch::Exact(s.clone()),
        Some(MatchPattern::Prefix(s)) => StringMatch::Prefix(non_empty(s, "prefix")?),
        Some(MatchPattern::Suffix(s)) => StringMatch::Suffix(non_empty(s, "suffix")?),
        Some(MatchPattern::Contains(s)) => StringMatch::Contains(non_empty(s, "contains")?),
        Some(MatchPattern::SafeRegex(r)) => StringMatch::Regex(Regex::new(&r.regex)?),
        Some(MatchPattern::Custom(_)) => bail!("custom string matchers are not supported"),
        None => bail!("StringMatcher has no match_pattern"),
    };
    Ok(StringMatcher {
        pattern,
        ignore_case: m.ignore_case,
    })
}

#[cfg(test)]
mod tests;

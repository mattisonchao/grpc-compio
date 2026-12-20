//! The composite filter (gRFC A103): an `ExtensionWithMatcher` around an
//! `envoy.extensions.filters.http.composite.v3.Composite`, whose unified
//! matcher picks, per call, the filters to run (`ExecuteFilterAction`) or
//! none (`SkipFilter`).

use prost::Message;

use super::experiments::Experiments;
use super::filter::HttpFilterConfig;
use super::unified_matcher::Matcher;
use super::{VResult, ValidationError, bail, per_million, type_name};
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::extensions::common::matching::v3 as matching_pb;
use crate::pb::envoy::extensions::filters::http::composite::v3 as composite_pb;
use crate::pb::xds::core::v3::TypedExtensionConfig;

pub(crate) const EXTENSION_WITH_MATCHER_TYPE: &str =
    "envoy.extensions.common.matching.v3.ExtensionWithMatcher";
pub(crate) const EXTENSION_WITH_MATCHER_PER_ROUTE_TYPE: &str =
    "envoy.extensions.common.matching.v3.ExtensionWithMatcherPerRoute";
const COMPOSITE_TYPE: &str = "envoy.extensions.filters.http.composite.v3.Composite";
const EXECUTE_TYPE: &str = "envoy.extensions.filters.http.composite.v3.ExecuteFilterAction";
const SKIP_TYPE: &str = "envoy.extensions.filters.common.matcher.action.v3.SkipFilter";
/// The deepest composite filters may nest in one another (gRFC A103).
pub(crate) const MAX_DEPTH: usize = 8;

/// Where a filter config runs, for the filters a composite filter may
/// hold (gRFC A103): a listener says whether it is a client's or a
/// server's; a route configuration doesn't, so its filters are checked
/// when a call runs them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    Client,
    Server,
    Either,
}

/// Parses one filter nested in a composite filter, by its config's type,
/// at composite depth `depth`. Supplied by the filter registry.
pub(crate) type NestedParser<'a> =
    &'a dyn Fn(&str, &str, Option<&[u8]>, Side, usize, &Experiments) -> VResult<HttpFilterConfig>;

/// The config of a composite filter (gRFC A103). Opaque: the matcher tree
/// and the filters it picks stay inside the crate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompositeConfig {
    /// `None`: the filter does nothing.
    matcher: Option<Matcher<Action>>,
}

/// What the matcher picks.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Action {
    Skip,
    Execute {
        /// By instance name, in order.
        filters: Vec<(String, HttpFilterConfig)>,
        /// The share of calls that run them; all when `None`.
        sample_per_million: Option<u32>,
    },
}

/// What a composite filter does with one call.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Chosen<'a> {
    /// Nothing: the call goes on to the next filter.
    Skip,
    /// These filters run, in order, before the next one.
    Run(&'a [(String, HttpFilterConfig)]),
    /// The matcher found nothing: the call fails with `UNAVAILABLE`.
    NoMatch,
}

impl CompositeConfig {
    /// What to do with a call whose headers `header` gives; `random`
    /// decides sampling.
    pub(crate) fn choose(
        &self,
        header: &dyn Fn(&str) -> Option<String>,
        random: &mut dyn FnMut() -> u64,
    ) -> Chosen<'_> {
        let Some(matcher) = &self.matcher else {
            return Chosen::Skip;
        };
        match matcher.find(header) {
            None => Chosen::NoMatch,
            Some(Action::Skip) => Chosen::Skip,
            Some(Action::Execute {
                filters,
                sample_per_million,
            }) => match sample_per_million {
                Some(share) if random() % 1_000_000 >= u64::from(*share) => Chosen::Skip,
                _ => Chosen::Run(filters),
            },
        }
    }
}

/// A listener's composite filter: an `ExtensionWithMatcher` around a
/// `Composite`. `depth` is 1 for a filter in the listener's list.
pub(crate) fn top_level(
    bytes: Option<&[u8]>,
    side: Side,
    depth: usize,
    experiments: &Experiments,
    nested: NestedParser<'_>,
) -> VResult<CompositeConfig> {
    let Some(bytes) = bytes else {
        bail!("ExtensionWithMatcher in a TypedStruct is not supported");
    };
    if depth > MAX_DEPTH {
        bail!("composite filters nest more than {MAX_DEPTH} deep");
    }
    let config = matching_pb::ExtensionWithMatcher::decode(bytes)
        .map_err(|e| ValidationError::new(format!("cannot decode ExtensionWithMatcher: {e}")))?;
    match config
        .extension_config
        .as_ref()
        .and_then(|c| c.typed_config.as_ref())
    {
        Some(any) if type_name(&any.type_url) == COMPOSITE_TYPE => {}
        Some(any) => bail!(
            "extension_config: only the composite filter is supported, not {}",
            type_name(&any.type_url)
        ),
        None => bail!("extension_config: missing"),
    }
    matcher(
        config.xds_matcher.as_ref(),
        side,
        depth,
        experiments,
        nested,
    )
    .map_err(|e| e.at("xds_matcher"))
}

/// A per-route override: its matcher replaces the filter's.
pub(crate) fn per_route(
    bytes: Option<&[u8]>,
    experiments: &Experiments,
    nested: NestedParser<'_>,
) -> VResult<CompositeConfig> {
    let Some(bytes) = bytes else {
        bail!("ExtensionWithMatcherPerRoute in a TypedStruct is not supported");
    };
    let config = matching_pb::ExtensionWithMatcherPerRoute::decode(bytes).map_err(|e| {
        ValidationError::new(format!("cannot decode ExtensionWithMatcherPerRoute: {e}"))
    })?;
    matcher(
        config.xds_matcher.as_ref(),
        Side::Either,
        1,
        experiments,
        nested,
    )
    .map_err(|e| e.at("xds_matcher"))
}

fn matcher(
    m: Option<&crate::pb::xds::r#type::matcher::v3::Matcher>,
    side: Side,
    depth: usize,
    experiments: &Experiments,
    nested: NestedParser<'_>,
) -> VResult<CompositeConfig> {
    let matcher = m
        .map(|m| Matcher::parse(m, &mut |a| action(a, side, depth, experiments, nested)))
        .transpose()?;
    Ok(CompositeConfig { matcher })
}

fn action(
    a: &TypedExtensionConfig,
    side: Side,
    depth: usize,
    experiments: &Experiments,
    nested: NestedParser<'_>,
) -> VResult<Action> {
    let Some(any) = a.typed_config.as_ref() else {
        bail!("no typed_config");
    };
    match type_name(&any.type_url) {
        SKIP_TYPE => Ok(Action::Skip),
        EXECUTE_TYPE => {
            let execute = composite_pb::ExecuteFilterAction::decode(&*any.value).map_err(|e| {
                ValidationError::new(format!("cannot decode ExecuteFilterAction: {e}"))
            })?;
            let configs: Vec<&core_pb::TypedExtensionConfig> =
                match (&execute.filter_chain, &execute.typed_config) {
                    (Some(chain), _) => chain.typed_config.iter().collect(),
                    (None, Some(one)) => vec![one],
                    (None, None) => {
                        bail!("ExecuteFilterAction: neither typed_config nor filter_chain")
                    }
                };
            if configs.is_empty() {
                bail!("ExecuteFilterAction: filter_chain is empty");
            }
            let mut filters = Vec::with_capacity(configs.len());
            for (i, c) in configs.into_iter().enumerate() {
                let at = |e: ValidationError| e.at(format!("filters[{i}] {:?}", c.name));
                let Some(any) = c.typed_config.as_ref() else {
                    return Err(at(ValidationError::new("no typed_config")));
                };
                let (tn, bytes) = super::extension_type(any).map_err(at)?;
                let config =
                    nested(&c.name, &tn, bytes, side, depth + 1, experiments).map_err(at)?;
                if config.is_terminal() {
                    return Err(at(ValidationError::new(
                        "a terminal filter can't be nested",
                    )));
                }
                filters.push((c.name.clone(), config));
            }
            let sample_per_million = match &execute.sample_percent {
                None => None,
                Some(sample) => match &sample.default_value {
                    Some(p) => Some(per_million(p).map_err(|e| e.at("sample_percent"))?),
                    None => bail!("sample_percent: default_value is missing"),
                },
            };
            Ok(Action::Execute {
                filters,
                sample_per_million,
            })
        }
        other => bail!("unsupported action {other}"),
    }
}

#[cfg(test)]
pub(crate) mod tests;

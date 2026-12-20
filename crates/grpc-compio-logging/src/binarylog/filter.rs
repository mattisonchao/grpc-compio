//! `GRPC_BINARY_LOG_FILTER`: which methods a binary log records, and how
//! much of their headers and messages (gRFC A16).

use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;

/// The environment variable that holds a [`Filter`].
pub const FILTER_ENV: &str = "GRPC_BINARY_LOG_FILTER";

/// How much of a logged call's payloads go into its entries.
///
/// Each limit is in bytes. Metadata entries are kept in order while they
/// fit within `header_bytes` (a pair counts its key and value lengths);
/// a message keeps its first `message_bytes` bytes. An entry that lost
/// anything is marked `payload_truncated`. Every event is logged either
/// way: a limit of 0 logs no metadata or message bytes, but still logs the
/// event and the message's length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Limits {
    /// The most metadata bytes logged per entry.
    pub header_bytes: usize,
    /// The most message bytes logged per entry.
    pub message_bytes: usize,
}

impl Limits {
    /// Keeps up to `header_bytes` metadata bytes and `message_bytes`
    /// message bytes per entry.
    pub const fn new(header_bytes: usize, message_bytes: usize) -> Self {
        Limits {
            header_bytes,
            message_bytes,
        }
    }

    /// Everything: headers and messages in full.
    pub const FULL: Limits = Limits {
        header_bytes: usize::MAX,
        message_bytes: usize::MAX,
    };
}

impl Default for Limits {
    fn default() -> Self {
        Limits::FULL
    }
}

/// Which methods a binary log records, and their [`Limits`]: the syntax of
/// `GRPC_BINARY_LOG_FILTER` (gRFC A16).
///
/// The filter is a comma-separated list of patterns:
///
/// | Pattern | Logs |
/// |---|---|
/// | `*` | every method (at most once) |
/// | `pkg.Service/*` | every method of `pkg.Service` (once per service) |
/// | `pkg.Service/Method` | that method (once per method) |
/// | `-pkg.Service/Method` | not that method |
///
/// Each pattern but an exclusion may end with limits in braces: `{h}` logs
/// headers in full and no message bytes, `{h:N}` the first N header bytes;
/// `{m}` and `{m:N}` do the same for messages, with no header bytes;
/// `{h;m}`, `{h:N;m}`, `{h;m:M}` and `{h:N;m:M}` set both. No braces log
/// both in full. A method's own pattern wins over its service's, which wins
/// over `*`.
///
/// ```
/// use grpc_compio_logging::binarylog::{Filter, Limits};
///
/// let filter: Filter = "*{h:256;m:256},pkg.Echo/*,-pkg.Echo/Secret".parse().unwrap();
/// assert_eq!(filter.limits("/pkg.Echo/Say"), Some(Limits::FULL));
/// assert_eq!(filter.limits("/pkg.Echo/Secret"), None);
/// assert_eq!(
///     filter.limits("/other.Svc/Call"),
///     Some(Limits::new(256, 256))
/// );
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Filter {
    all: Option<Limits>,
    services: HashMap<String, Limits>,
    /// A method's limits, or `None` when it is excluded.
    methods: HashMap<String, Option<Limits>>,
}

/// Why a filter does not parse.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum FilterError {
    /// A pattern is not `*`, `service/*`, `service/method` or
    /// `-service/method`, or its limits are not one of the forms allowed.
    #[error("invalid binary log pattern {0:?}")]
    Invalid(String),
    /// `*` appears twice, or a service or method has two patterns.
    #[error("binary log pattern {0:?} repeats an earlier one")]
    Duplicate(String),
    /// An exclusion has limits, or excludes more than one method.
    #[error("binary log exclusion {0:?} must name one method, without limits")]
    BadExclusion(String),
}

impl Filter {
    /// A filter that logs nothing.
    pub fn new() -> Self {
        Filter::default()
    }

    /// The filter in `GRPC_BINARY_LOG_FILTER`, if it is set.
    pub fn from_env() -> Result<Option<Filter>, FilterError> {
        match std::env::var(FILTER_ENV) {
            Ok(value) => value.parse().map(Some),
            Err(_) => Ok(None),
        }
    }

    /// The limits for calls to `path` (`/pkg.Service/Method`, or the same
    /// without the leading `/`), or `None` when they are not logged.
    pub fn limits(&self, path: &str) -> Option<Limits> {
        let name = path.strip_prefix('/').unwrap_or(path);
        if let Some(method) = self.methods.get(name) {
            return *method;
        }
        if let Some((service, _)) = name.rsplit_once('/')
            && let Some(limits) = self.services.get(service)
        {
            return Some(*limits);
        }
        self.all
    }

    /// Whether the filter logs no method at all.
    pub fn is_empty(&self) -> bool {
        self.all.is_none() && self.services.is_empty() && self.methods.values().all(Option::is_none)
    }

    fn add(&mut self, pattern: &str) -> Result<(), FilterError> {
        let invalid = || FilterError::Invalid(pattern.to_owned());
        let duplicate = || FilterError::Duplicate(pattern.to_owned());
        let (body, limits) = match pattern.find('{') {
            Some(at) => {
                let braces = &pattern[at..];
                let inner = braces
                    .strip_prefix('{')
                    .and_then(|b| b.strip_suffix('}'))
                    .ok_or_else(invalid)?;
                (
                    &pattern[..at],
                    Some(parse_limits(inner).ok_or_else(invalid)?),
                )
            }
            None => (pattern, None),
        };
        if let Some(excluded) = body.strip_prefix('-') {
            let (service, method) = split(excluded).ok_or_else(invalid)?;
            if limits.is_some() || method == "*" {
                return Err(FilterError::BadExclusion(pattern.to_owned()));
            }
            let name = format!("{service}/{method}");
            if self.methods.insert(name, None).is_some() {
                return Err(duplicate());
            }
            return Ok(());
        }
        let limits = limits.unwrap_or(Limits::FULL);
        if body == "*" {
            if self.all.replace(limits).is_some() {
                return Err(duplicate());
            }
            return Ok(());
        }
        let (service, method) = split(body).ok_or_else(invalid)?;
        let fresh = if method == "*" {
            self.services.insert(service.to_owned(), limits).is_none()
        } else {
            self.methods
                .insert(format!("{service}/{method}"), Some(limits))
                .is_none()
        };
        if fresh { Ok(()) } else { Err(duplicate()) }
    }
}

impl FromStr for Filter {
    type Err = FilterError;

    /// Parses the patterns of `GRPC_BINARY_LOG_FILTER`. An empty string
    /// is a filter that logs nothing.
    fn from_str(s: &str) -> Result<Self, FilterError> {
        let mut filter = Filter::new();
        if s.trim().is_empty() {
            return Ok(filter);
        }
        for pattern in s.split(',') {
            filter.add(pattern.trim())?;
        }
        Ok(filter)
    }
}

impl fmt::Display for Limits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let limit = |n: usize| {
            if n == usize::MAX {
                String::new()
            } else {
                format!(":{n}")
            }
        };
        match (self.header_bytes, self.message_bytes) {
            (h, 0) => write!(f, "{{h{}}}", limit(h)),
            (0, m) => write!(f, "{{m{}}}", limit(m)),
            (h, m) => write!(f, "{{h{};m{}}}", limit(h), limit(m)),
        }
    }
}

/// `service/method` of a pattern, each part a name (or `*` for the
/// method). Services are dotted names; neither part may be empty.
fn split(body: &str) -> Option<(&str, &str)> {
    let (service, method) = body.split_once('/')?;
    let name = |s: &str| {
        !s.is_empty()
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-')
    };
    (name(service) && (method == "*" || name(method))).then_some((service, method))
}

/// The limits inside braces: `h`, `h:N`, `m`, `m:N`, or an `h` form and an
/// `m` form joined by `;`.
fn parse_limits(inner: &str) -> Option<Limits> {
    let one = |part: &str, key: char| -> Option<usize> {
        let rest = part.strip_prefix(key)?;
        if rest.is_empty() {
            return Some(usize::MAX);
        }
        let digits = rest.strip_prefix(':')?;
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        digits.parse().ok()
    };
    match inner.split_once(';') {
        Some((h, m)) => Some(Limits {
            header_bytes: one(h, 'h')?,
            message_bytes: one(m, 'm')?,
        }),
        None => match inner.chars().next()? {
            'h' => Some(Limits {
                header_bytes: one(inner, 'h')?,
                message_bytes: 0,
            }),
            'm' => Some(Limits {
                header_bytes: 0,
                message_bytes: one(inner, 'm')?,
            }),
            _ => None,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(s: &str) -> Filter {
        s.parse().unwrap_or_else(|e| panic!("{s:?}: {e}"))
    }

    fn limits(h: usize, m: usize) -> Option<Limits> {
        Some(Limits {
            header_bytes: h,
            message_bytes: m,
        })
    }

    const ALL: usize = usize::MAX;

    #[test]
    fn everything() {
        let f = parse("*");
        assert_eq!(f.limits("/a.B/C"), Some(Limits::FULL));
        assert_eq!(f.limits("a.B/C"), Some(Limits::FULL));
        assert!(!f.is_empty());
    }

    #[test]
    fn empty_logs_nothing() {
        for s in ["", "  "] {
            let f = parse(s);
            assert!(f.is_empty());
            assert_eq!(f.limits("/a.B/C"), None);
        }
    }

    #[test]
    fn limit_forms() {
        for (suffix, want) in [
            ("", limits(ALL, ALL)),
            ("{h}", limits(ALL, 0)),
            ("{h:256}", limits(256, 0)),
            ("{m}", limits(0, ALL)),
            ("{m:128}", limits(0, 128)),
            ("{h;m}", limits(ALL, ALL)),
            ("{h:10;m}", limits(10, ALL)),
            ("{h;m:20}", limits(ALL, 20)),
            ("{h:10;m:20}", limits(10, 20)),
            ("{h:0;m:0}", limits(0, 0)),
        ] {
            for pattern in ["*", "a.B/*", "a.B/C"] {
                let f = parse(&format!("{pattern}{suffix}"));
                assert_eq!(f.limits("/a.B/C"), want, "{pattern}{suffix}");
            }
        }
    }

    #[test]
    fn method_beats_service_beats_all() {
        let f = parse("*{h:1},a.B/*{h:2},a.B/C{h:3},-a.B/D");
        assert_eq!(f.limits("/a.B/C"), limits(3, 0));
        assert_eq!(f.limits("/a.B/E"), limits(2, 0));
        assert_eq!(f.limits("/a.B/D"), None);
        assert_eq!(f.limits("/x.Y/Z"), limits(1, 0));
        // Order in the list doesn't matter.
        let g = parse("-a.B/D,a.B/C{h:3},a.B/*{h:2},*{h:1}");
        assert_eq!(f, g);
    }

    #[test]
    fn without_all_only_named_methods() {
        let f = parse("a.B/*, c.D/E{m:5}");
        assert_eq!(f.limits("/a.B/X"), Some(Limits::FULL));
        assert_eq!(f.limits("/c.D/E"), limits(0, 5));
        assert_eq!(f.limits("/c.D/F"), None);
        assert_eq!(f.limits("/x.Y/Z"), None);
    }

    #[test]
    fn only_exclusions_log_nothing() {
        let f = parse("-a.B/C");
        assert!(f.is_empty());
        assert_eq!(f.limits("/a.B/C"), None);
        assert_eq!(f.limits("/a.B/D"), None);
    }

    #[test]
    fn duplicates_fail() {
        for s in [
            "*,*",
            "*{h},*{m}",
            "a.B/*,a.B/*{h}",
            "a.B/C,a.B/C",
            "a.B/C,-a.B/C",
            "-a.B/C,-a.B/C",
        ] {
            assert!(
                matches!(s.parse::<Filter>(), Err(FilterError::Duplicate(_))),
                "{s}"
            );
        }
    }

    #[test]
    fn bad_exclusions_fail() {
        for s in ["-a.B/C{h}", "-a.B/*", "-a.B/C{m:1}"] {
            assert!(
                matches!(s.parse::<Filter>(), Err(FilterError::BadExclusion(_))),
                "{s}"
            );
        }
    }

    #[test]
    fn malformed_fail() {
        for s in [
            "-*",
            "a.B",
            "/a.B/C",
            "a.B/",
            "a.B/C/D",
            "a.B/C{",
            "a.B/C{}",
            "a.B/C{x}",
            "a.B/C{h:}",
            "a.B/C{h:-1}",
            "a.B/C{h:1;}",
            "a.B/C{m;h}",
            "a.B/C{h;m;h}",
            "a.B/C{h}x",
            "a.B/C{h:99999999999999999999999}",
            "*,",
            ",*",
            "a B/C",
        ] {
            assert!(
                matches!(s.parse::<Filter>(), Err(FilterError::Invalid(_))),
                "{s}: {:?}",
                s.parse::<Filter>()
            );
        }
    }

    #[test]
    fn limits_display_as_suffixes() {
        for (l, s) in [
            (limits(ALL, 0), "{h}"),
            (limits(3, 0), "{h:3}"),
            (limits(0, ALL), "{m}"),
            (limits(ALL, ALL), "{h;m}"),
            (limits(1, 2), "{h:1;m:2}"),
        ] {
            assert_eq!(l.unwrap().to_string(), s);
            assert_eq!(parse(&format!("*{s}")).limits("a.B/C"), l);
        }
    }
}

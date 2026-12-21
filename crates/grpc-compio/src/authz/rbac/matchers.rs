//! Matchers: strings, headers and CIDR ranges.

#[allow(clippy::wildcard_imports)]
use super::*;

/// How a string is matched: a principal, a path, a header value.
#[derive(Clone)]
pub struct StringMatch {
    pub(super) kind: StringKind,
    pub(super) ignore_case: bool,
}

#[derive(Clone)]
pub(super) enum StringKind {
    Exact(String),
    Prefix(String),
    Suffix(String),
    Contains(String),
    Present,
    Custom(Arc<dyn Fn(&str) -> bool + Send + Sync>),
}

impl fmt::Debug for StringMatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let case = if self.ignore_case { " (any case)" } else { "" };
        match &self.kind {
            StringKind::Exact(s) => write!(f, "exact {s:?}{case}"),
            StringKind::Prefix(s) => write!(f, "prefix {s:?}{case}"),
            StringKind::Suffix(s) => write!(f, "suffix {s:?}{case}"),
            StringKind::Contains(s) => write!(f, "contains {s:?}{case}"),
            StringKind::Present => f.write_str("present"),
            StringKind::Custom(_) => f.write_str("custom"),
        }
    }
}

impl StringMatch {
    pub(super) fn of(kind: StringKind) -> Self {
        StringMatch {
            kind,
            ignore_case: false,
        }
    }

    /// Exactly `value`.
    pub fn exact(value: impl Into<String>) -> Self {
        Self::of(StringKind::Exact(value.into()))
    }

    /// Starting with `prefix`.
    pub fn prefix(prefix: impl Into<String>) -> Self {
        Self::of(StringKind::Prefix(prefix.into()))
    }

    /// Ending with `suffix`.
    pub fn suffix(suffix: impl Into<String>) -> Self {
        Self::of(StringKind::Suffix(suffix.into()))
    }

    /// Containing `part`.
    pub fn contains(part: impl Into<String>) -> Self {
        Self::of(StringKind::Contains(part.into()))
    }

    /// Any non-empty value.
    pub fn present() -> Self {
        Self::of(StringKind::Present)
    }

    /// Whatever `matches` says: for matchers grpc-compio doesn't have, such
    /// as xDS's `safe_regex`.
    pub fn custom(matches: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        Self::of(StringKind::Custom(Arc::new(matches)))
    }

    /// Compares ASCII letters without regard to case. No effect on
    /// `present` and `custom`.
    pub fn ignore_case(mut self, ignore: bool) -> Self {
        self.ignore_case = ignore;
        self
    }

    /// A gRFC A43 pattern: `*` (present), `abc*` (prefix), `*abc`
    /// (suffix), or `abc` (exact). A trailing star wins over a leading one,
    /// and a star elsewhere is a plain character.
    pub fn from_pattern(pattern: &str) -> Self {
        if pattern == "*" {
            Self::present()
        } else if let Some(prefix) = pattern.strip_suffix('*') {
            Self::prefix(prefix)
        } else if let Some(suffix) = pattern.strip_prefix('*') {
            Self::suffix(suffix)
        } else {
            Self::exact(pattern)
        }
    }

    /// The value of an exact matcher, and whether it ignores case.
    #[cfg(all(feature = "tls", feature = "client"))]
    pub(crate) fn exact_value(&self) -> Option<(&str, bool)> {
        match &self.kind {
            StringKind::Exact(value) => Some((value, self.ignore_case)),
            _ => None,
        }
    }

    /// Whether `value` matches.
    pub fn matches(&self, value: &str) -> bool {
        let fold = |s: &str| -> String {
            if self.ignore_case {
                s.to_ascii_lowercase()
            } else {
                s.to_owned() // coverage: unreachable (case folding runs only when case is ignored)
            }
        };
        match &self.kind {
            StringKind::Present => !value.is_empty(),
            StringKind::Custom(matches) => matches(value),
            StringKind::Exact(s) if !self.ignore_case => value == s,
            StringKind::Prefix(s) if !self.ignore_case => value.starts_with(s.as_str()),
            StringKind::Suffix(s) if !self.ignore_case => value.ends_with(s.as_str()),
            StringKind::Contains(s) if !self.ignore_case => value.contains(s.as_str()),
            StringKind::Exact(s) => fold(value) == fold(s),
            StringKind::Prefix(s) => fold(value).starts_with(&fold(s)),
            StringKind::Suffix(s) => fold(value).ends_with(&fold(s)),
            StringKind::Contains(s) => fold(value).contains(&fold(s)),
        }
    }
}

/// How a header is matched.
#[derive(Clone, Debug)]
pub struct HeaderMatch {
    pub(super) name: String,
    pub(super) test: HeaderTest,
    pub(super) invert: bool,
}

#[derive(Clone, Debug)]
pub(super) enum HeaderTest {
    Value(StringMatch),
    Present(bool),
    /// An integer in `[start, end)`.
    Range(i64, i64),
}

impl HeaderMatch {
    pub(super) fn of(name: &str, test: HeaderTest) -> Self {
        HeaderMatch {
            name: name.to_ascii_lowercase(),
            test,
            invert: false,
        }
    }

    /// Header `name` (any case) has a value `value` matches. Several values
    /// of one header are joined with `,` first; binary (`-bin`) headers
    /// are matched in their base64 form, as sent. The pseudo-headers
    /// `:path`, `:authority` and `:method` match the request's.
    pub fn value(name: &str, value: StringMatch) -> Self {
        Self::of(name, HeaderTest::Value(value))
    }

    /// Header `name` is present (`true`) or absent (`false`).
    pub fn present(name: &str, present: bool) -> Self {
        Self::of(name, HeaderTest::Present(present))
    }

    /// Header `name` is an integer in `[start, end)`.
    pub fn range(name: &str, start: i64, end: i64) -> Self {
        Self::of(name, HeaderTest::Range(start, end))
    }

    /// Matches where it otherwise wouldn't, and the other way round; but a
    /// missing header never matches a value or range test, inverted or not
    /// (gRFC A41).
    pub fn invert(mut self, invert: bool) -> Self {
        self.invert = invert;
        self
    }

    pub(super) fn matches(&self, facts: &Facts<'_>) -> bool {
        let value = facts.header(&self.name);
        let matched = match (&self.test, &value) {
            (HeaderTest::Present(present), _) => value.is_some() == *present,
            // A missing header matches no value test, inverted or not.
            (_, None) => return false,
            (HeaderTest::Value(test), Some(value)) => test.matches(value),
            (HeaderTest::Range(start, end), Some(value)) => {
                value.parse::<i64>().is_ok_and(|n| *start <= n && n < *end)
            }
        };
        matched != self.invert
    }
}

/// An IP address range: an address and the length of its prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cidr {
    pub(super) addr: IpAddr,
    pub(super) prefix_len: u8,
}

/// Why [`Cidr::new`] refused a range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum CidrError {
    /// The prefix length is longer than the address.
    #[error("prefix length {0} is longer than the address")]
    PrefixTooLong(u8),
}

impl Cidr {
    /// The addresses whose first `prefix_len` bits are those of `addr`.
    ///
    /// # Errors
    ///
    /// [`CidrError`] if `prefix_len` is over 32 for IPv4, or 128 for IPv6.
    pub fn new(addr: IpAddr, prefix_len: u8) -> Result<Self, CidrError> {
        let bits = if addr.is_ipv4() { 32 } else { 128 };
        if prefix_len > bits {
            return Err(CidrError::PrefixTooLong(prefix_len));
        }
        Ok(Cidr { addr, prefix_len })
    }

    /// Whether `ip` is in the range. An IPv4 address is never in an IPv6
    /// range, or the other way round.
    pub fn contains(&self, ip: IpAddr) -> bool {
        let (ours, theirs, bits) = match (self.addr, ip) {
            (IpAddr::V4(a), IpAddr::V4(b)) => (u32::from(a) as u128, u32::from(b) as u128, 32),
            (IpAddr::V6(a), IpAddr::V6(b)) => (u128::from(a), u128::from(b), 128),
            _ => return false,
        };
        if self.prefix_len == 0 {
            return true;
        }
        let shift = bits - u32::from(self.prefix_len);
        ours >> shift == theirs >> shift
    }
}

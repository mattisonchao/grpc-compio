//! HTTP/3 discovery: what servers advertise in `alt-svc` (RFC 7838), and
//! whether to try HTTP/3 with each.
//!
//! A server that also speaks HTTP/3 says so on its h2 responses:
//! `alt-svc: h3=":443"; ma=86400`. The client remembers that per server
//! (its authority, `host:port`) for the advertised lifetime, and new
//! connections to it try HTTP/3 first. When QUIC fails (UDP blocked, a
//! handshake that doesn't finish), the client keeps using h2 and tries
//! HTTP/3 again only after a backoff that doubles with each failure.
//!
//! [`Http3Cache`] is the sans-IO state machine, with the time passed in;
//! each core keeps one ([`with_cache`]).

use std::cell::RefCell;
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// The lifetime of an advertisement without `ma` (RFC 7838: 24 hours).
const DEFAULT_MAX_AGE: Duration = Duration::from_secs(24 * 3600);

/// The first wait before trying HTTP/3 again after it failed.
pub(crate) const FIRST_BACKOFF: Duration = Duration::from_secs(1);

/// The longest wait between HTTP/3 attempts.
pub(crate) const MAX_BACKOFF: Duration = Duration::from_secs(300);

/// One `alt-svc` header, as far as HTTP/3 goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Parsed {
    /// `clear`: forget what the server advertised.
    Clear,
    /// HTTP/3 on the same host at `port`, for `max_age`; `None` when the
    /// header names no usable HTTP/3 alternative.
    Http3(Option<(u16, Duration)>),
}

/// Parses an `alt-svc` value. Only `h3` on the same host is taken: an
/// alternative on another host would need that host's certificate checked
/// against this one, which grpc-compio doesn't do.
pub(crate) fn parse(value: &str) -> Parsed {
    let value = value.trim();
    if value.eq_ignore_ascii_case("clear") {
        return Parsed::Clear;
    }
    let found = split_unquoted(value, ',')
        .into_iter()
        .find_map(|alternative| {
            let mut parts = split_unquoted(alternative, ';').into_iter();
            let (protocol, authority) = parts.next()?.split_once('=')?;
            if protocol.trim() != "h3" {
                return None;
            }
            let authority = authority.trim().strip_prefix('"')?.strip_suffix('"')?;
            let (host, port) = authority.rsplit_once(':')?;
            if !host.is_empty() {
                return None;
            }
            let port = port.parse::<u16>().ok().filter(|&p| p != 0)?;
            let mut max_age = DEFAULT_MAX_AGE;
            for param in parts {
                if let Some((name, value)) = param.split_once('=')
                    && name.trim().eq_ignore_ascii_case("ma")
                {
                    max_age = Duration::from_secs(value.trim().trim_matches('"').parse().ok()?);
                }
            }
            Some((port, max_age))
        });
    Parsed::Http3(found)
}

/// Splits `s` at `sep`, except inside double quotes.
fn split_unquoted(s: &str, sep: char) -> Vec<&str> {
    let mut parts = Vec::new();
    let (mut start, mut quoted) = (0, false);
    for (i, c) in s.char_indices() {
        match c {
            '"' => quoted = !quoted,
            c if c == sep && !quoted => {
                parts.push(&s[start..i]);
                start = i + c.len_utf8();
            }
            _ => {}
        }
    }
    parts.push(&s[start..]);
    parts
}

#[derive(Debug, Clone, Default)]
struct Entry {
    /// The advertised HTTP/3 port and until when it holds.
    advertised: Option<(u16, Instant)>,
    /// HTTP/3 failed this many times in a row.
    failures: u32,
    /// No HTTP/3 attempt before this.
    retry_at: Option<Instant>,
}

/// What each server advertised, and how HTTP/3 went with it.
#[derive(Debug, Default)]
pub(crate) struct Http3Cache {
    servers: HashMap<String, Entry>,
}

impl Http3Cache {
    /// The server `authority` sent `alt-svc: value` at `now`. Returns
    /// whether its h2 connection should make way for HTTP/3: the server
    /// advertises it, and no backoff holds it back.
    pub(crate) fn advertised(&mut self, authority: &str, value: &str, now: Instant) -> bool {
        match parse(value) {
            Parsed::Clear => {
                self.servers.remove(authority);
                false
            }
            Parsed::Http3(None) => false,
            Parsed::Http3(Some((port, max_age))) => {
                let entry = self.servers.entry(authority.to_owned()).or_default();
                entry.advertised = Some((port, now + max_age));
                entry.retry_at.is_none_or(|at| at <= now)
            }
        }
    }

    /// The HTTP/3 port to try for `authority` at `now`, if it advertised one
    /// that hasn't expired and no backoff holds.
    pub(crate) fn http3_port(&self, authority: &str, now: Instant) -> Option<u16> {
        let entry = self.servers.get(authority)?;
        let (port, until) = entry.advertised?;
        if until <= now || entry.retry_at.is_some_and(|at| at > now) {
            return None;
        }
        Some(port)
    }

    /// HTTP/3 to `authority` worked: no more backoff.
    pub(crate) fn succeeded(&mut self, authority: &str) {
        if let Some(entry) = self.servers.get_mut(authority) {
            entry.failures = 0;
            entry.retry_at = None;
        }
    }

    /// HTTP/3 to `authority` failed at `now`: wait before trying again,
    /// twice as long as last time, up to [`MAX_BACKOFF`].
    pub(crate) fn failed(&mut self, authority: &str, now: Instant) {
        let entry = self.servers.entry(authority.to_owned()).or_default();
        let backoff = FIRST_BACKOFF
            .saturating_mul(1 << entry.failures.min(16))
            .min(MAX_BACKOFF);
        entry.failures = entry.failures.saturating_add(1);
        entry.retry_at = Some(now + backoff);
    }
}

thread_local! {
    /// This core's view of which servers speak HTTP/3.
    static CACHE: RefCell<Http3Cache> = RefCell::new(Http3Cache::default());
}

#[cfg(grpc_compio_sim)]
thread_local! {
    /// The simulator run the cache belongs to.
    static CACHE_RUN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Runs `f` on this core's cache.
pub(crate) fn with_cache<T>(f: impl FnOnce(&mut Http3Cache) -> T) -> T {
    // Under the simulator, every seed of a test runs on one thread and its
    // servers get the same addresses: a cache from the last seed would
    // change this one, which a replay of this seed alone would not see.
    #[cfg(grpc_compio_sim)]
    {
        let run = crate::rt::sim::run_id();
        if CACHE_RUN.with(|r| r.replace(run)) != run {
            CACHE.with(|cache| *cache.borrow_mut() = Http3Cache::default());
        }
    }
    CACHE.with(|cache| f(&mut cache.borrow_mut()))
}

#[cfg(test)]
mod tests;

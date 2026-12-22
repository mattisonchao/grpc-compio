//! HTTP CONNECT proxies (gRFC A1): which proxy a connection goes through,
//! and the CONNECT handshake that opens a tunnel through it, as a sans-IO
//! state machine.

use std::fmt;
use std::future::poll_fn;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll};

use base64::Engine;
use bytes::{Bytes, BytesMut};
use http::Uri;
use percent_encoding::percent_decode_str;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::routing::SlotId;

/// An HTTP proxy that connections are tunneled through with `CONNECT`.
///
/// ```
/// use grpc_compio::client::{Endpoint, Proxy};
///
/// let proxy = Proxy::new("http://user:secret@proxy.internal:3128")?;
/// let endpoint = Endpoint::from_static("http://api.example.com").proxy(proxy);
/// # Ok::<(), grpc_compio::client::ProxyError>(())
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct Proxy {
    host: String,
    port: u16,
    auth: Option<(String, String)>,
}

/// A proxy address that can't be used.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum ProxyError {
    /// The address can't be parsed or used; `why` says why.
    #[error("invalid proxy {address:?}: {why}")]
    Invalid {
        /// The address given.
        address: String,
        /// What is wrong with it.
        why: &'static str,
    },
}

impl fmt::Debug for Proxy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never the password.
        f.debug_struct("Proxy")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.auth.as_ref().map(|(user, _)| user))
            .finish()
    }
}

impl Proxy {
    /// A proxy from `http://[user:password@]host[:port]`, or `host[:port]`.
    /// The port defaults to 80. A user and password in the address are
    /// sent as `Proxy-Authorization: Basic`; they may be percent-encoded.
    pub fn new(address: &str) -> Result<Self, ProxyError> {
        let error = |why| ProxyError::Invalid {
            address: address.to_owned(),
            why,
        };
        let rest = match address.split_once("://") {
            Some((scheme, rest)) if scheme.eq_ignore_ascii_case("http") => rest,
            Some(_) => return Err(error("only http:// proxies are supported")),
            None => address,
        };
        // Drop any path.
        let rest = rest.split('/').next().unwrap_or_default();
        let (auth, host_port) = match rest.rsplit_once('@') {
            Some((auth, host_port)) => {
                let (user, password) = auth.split_once(':').unwrap_or((auth, ""));
                let decode = |s: &str| {
                    percent_decode_str(s)
                        .decode_utf8()
                        .map(|s| s.into_owned())
                        .map_err(|_| error("the user or password is not UTF-8"))
                };
                (Some((decode(user)?, decode(password)?)), host_port)
            }
            None => (None, rest),
        };
        if host_port.is_empty() {
            return Err(error("no host"));
        }
        let (host, port) = match host_port.strip_prefix('[') {
            Some(v6) => {
                let (ip, after) = v6
                    .split_once(']')
                    .ok_or_else(|| error("bad IPv6 address"))?;
                ip.parse::<std::net::Ipv6Addr>()
                    .map_err(|_| error("bad IPv6 address"))?;
                (format!("[{ip}]"), after.strip_prefix(':'))
            }
            None => match host_port.split_once(':') {
                Some((host, port)) => (host.to_owned(), Some(port)),
                None => (host_port.to_owned(), None),
            },
        };
        if host.is_empty() || (!host.starts_with('[') && host.contains([' ', '@'])) {
            return Err(error("bad host"));
        }
        let port = match port {
            Some(port) => port.parse().map_err(|_| error("bad port"))?,
            None => 80,
        };
        Ok(Proxy { host, port, auth })
    }

    /// Sends `Proxy-Authorization: Basic` with `user` and `password`.
    pub fn basic_auth(mut self, user: impl Into<String>, password: impl Into<String>) -> Self {
        self.auth = Some((user.into(), password.into()));
        self
    }

    /// The proxy's host, as given (IPv6 addresses keep their brackets).
    pub fn host(&self) -> &str {
        &self.host
    }

    /// The proxy's port.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The host without IPv6 brackets, for resolving.
    pub(crate) fn bare_host(&self) -> &str {
        self.host.trim_start_matches('[').trim_end_matches(']')
    }

    /// Everything that tells proxies apart, as one string.
    pub(crate) fn key(&self) -> String {
        match &self.auth {
            None => format!("{}:{}", self.host, self.port),
            Some((user, password)) => {
                format!("{}:{}:{user:?}:{password:?}", self.host, self.port)
            }
        }
    }
}

impl From<SocketAddr> for Proxy {
    /// A proxy at `address`, with no credentials: as xDS gives one per
    /// endpoint (gRFC A86).
    fn from(address: SocketAddr) -> Self {
        Proxy {
            host: match address.ip() {
                IpAddr::V4(ip) => ip.to_string(),
                IpAddr::V6(ip) => format!("[{ip}]"),
            },
            port: address.port(),
            auth: None,
        }
    }
}

/// Where a channel's proxy comes from.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) enum ProxySetting {
    /// From the environment, as gRPC does (the default).
    #[default]
    Env,
    Explicit(Proxy),
    /// Never through a proxy.
    Off,
}

impl ProxySetting {
    /// The proxy a connection to `host:port` goes through, if any.
    pub(crate) fn for_target(&self, host: &str, port: u16) -> Option<Proxy> {
        match self {
            ProxySetting::Off => None,
            ProxySetting::Explicit(proxy) => Some(proxy.clone()),
            ProxySetting::Env => from_env(|name| std::env::var(name).ok(), host, port)
                .unwrap_or_else(|error| {
                    tracing::warn!(%error, "ignoring the proxy environment variable");
                    None
                }),
        }
    }
}

/// The proxy that `env` names for a connection to `host:port`: from
/// `grpc_proxy`, else `https_proxy`, else `http_proxy` (each also in upper
/// case), unless `no_grpc_proxy` (else `no_proxy`) excludes the target.
pub(crate) fn from_env(
    env: impl Fn(&str) -> Option<String>,
    host: &str,
    port: u16,
) -> Result<Option<Proxy>, ProxyError> {
    let get = |name: &str| {
        env(name)
            .or_else(|| env(&name.to_ascii_uppercase()))
            .filter(|v| !v.trim().is_empty())
    };
    let Some(address) = ["grpc_proxy", "https_proxy", "http_proxy"]
        .into_iter()
        .find_map(get)
    else {
        return Ok(None);
    };
    let excluded = ["no_grpc_proxy", "no_proxy"]
        .into_iter()
        .find_map(get)
        .is_some_and(|list| excluded(&list, host, port));
    if excluded {
        return Ok(None);
    }
    Proxy::new(address.trim()).map(Some)
}

/// Whether the `no_proxy` list `list` excludes `host:port`. Entries are
/// separated by commas or spaces:
///
/// - `*` excludes everything;
/// - a domain (`example.com` or `.example.com`) excludes it and its
///   subdomains;
/// - an IP address excludes that address, and `ip/prefix` a whole range;
/// - any of those with `:port` excludes only that port.
pub(crate) fn excluded(list: &str, host: &str, port: u16) -> bool {
    let host = host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.')
        .to_ascii_lowercase();
    let ip = host.parse::<IpAddr>().ok();
    list.split([',', ' '])
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .any(|entry| {
            if entry == "*" {
                return true;
            }
            let (entry, entry_port) = split_port(entry);
            if entry_port.is_some_and(|p| p != port) {
                return false;
            }
            let entry = entry.to_ascii_lowercase();
            if let Some((net, prefix)) = entry.split_once('/') {
                return match (ip, net.parse::<IpAddr>(), prefix.parse::<u32>()) {
                    (Some(ip), Ok(net), Ok(prefix)) => in_range(ip, net, prefix),
                    _ => false,
                };
            }
            let entry = entry.trim_end_matches('.');
            if let Ok(entry_ip) = entry.parse::<IpAddr>() {
                return ip == Some(entry_ip);
            }
            let domain = entry.trim_start_matches("*.").trim_start_matches('.');
            !domain.is_empty()
                && (host == domain
                    || host
                        .strip_suffix(domain)
                        .is_some_and(|rest| rest.ends_with('.')))
        })
}

/// `host:port`, `[v6]:port`, or no port.
fn split_port(entry: &str) -> (&str, Option<u16>) {
    if let Some(rest) = entry.strip_prefix('[') {
        return match rest.split_once(']') {
            Some((ip, port)) => (ip, port.strip_prefix(':').and_then(|p| p.parse().ok())),
            None => (entry, None),
        };
    }
    match entry.rsplit_once(':') {
        // One colon: a port. More: a bare IPv6 address.
        Some((host, port)) if !host.contains(':') => match port.parse() {
            Ok(port) => (host, Some(port)),
            Err(_) => (entry, None),
        },
        _ => (entry, None),
    }
}

fn in_range(ip: IpAddr, net: IpAddr, prefix: u32) -> bool {
    match (ip, net) {
        (IpAddr::V4(ip), IpAddr::V4(net)) if prefix <= 32 => {
            let mask = u32::MAX.checked_shl(32 - prefix).unwrap_or(0);
            u32::from(ip) & mask == u32::from(net) & mask
        }
        (IpAddr::V6(ip), IpAddr::V6(net)) if prefix <= 128 => {
            let mask = u128::MAX.checked_shl(128 - prefix).unwrap_or(0);
            u128::from(ip) & mask == u128::from(net) & mask
        }
        _ => false,
    }
}

/// The `host:port` a CONNECT asks for: `uri`'s, with the scheme's default
mod connect;

pub(crate) use self::connect::*;

#[cfg(test)]
mod tests;

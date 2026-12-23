//! Stateful session cookies (gRFC A55, with the cluster from gRFC A60 and
//! the address lists of gRFC A61).
//!
//! The session cookie holds `<ip:port>[,<ip:port>...];<cluster>`,
//! base64-encoded: every address of the endpoint that served the call. A
//! call that carries it goes back to that endpoint (through the
//! `xds_override_host_experimental` policy), at any of the addresses that
//! is still one of its endpoints, as long as the call routes to the same
//! cluster; a response from another endpoint, or from the same one with
//! other addresses, sets a new cookie.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;

use crate::resource::filter::SessionCookie;
use grpc_compio::Status;
use grpc_compio::client::__internal::OverrideHost;
use grpc_compio::client::__internal::{FilterRequest, FilterStart, RouteFilter, RouteFilterCall};
use grpc_compio::metadata::MetadataMap;

/// The endpoint and cluster a session cookie names.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Session {
    /// The endpoint's addresses (at least one).
    pub addresses: Vec<SocketAddr>,
    /// The cluster it belongs to; empty in cookies without one (A55).
    pub cluster: String,
}

/// The session the request's `cookie` header values name with cookie
/// `name`, if any. Malformed cookies are ignored.
pub fn from_request<'a>(cookies: impl IntoIterator<Item = &'a str>, name: &str) -> Option<Session> {
    for header in cookies {
        for pair in header.split(';') {
            let Some((k, v)) = pair.trim().split_once('=') else {
                continue;
            };
            if k != name {
                continue;
            }
            let v = v.trim_matches('"');
            let decoded = STANDARD.decode(v).ok()?;
            let text = String::from_utf8(decoded).ok()?;
            let (list, cluster) = match text.split_once(';') {
                Some((a, c)) => (a, c),
                None => (text.as_str(), ""),
            };
            let addresses = list
                .split(',')
                .map(|a| a.trim().parse().ok())
                .collect::<Option<Vec<SocketAddr>>>()?;
            return Some(Session {
                addresses,
                cluster: cluster.to_owned(),
            });
        }
    }
    None
}

/// `addresses` as a cookie (and [`OverrideHost`]) lists them.
fn joined(addresses: &[SocketAddr]) -> String {
    let mut out = String::new();
    for (i, a) in addresses.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&a.to_string());
    }
    out
}

/// The `set-cookie` header value that pins later calls to the endpoint
/// with `addresses` in `cluster`.
pub fn set_cookie(cookie: &SessionCookie, addresses: &[SocketAddr], cluster: &str) -> String {
    let value = STANDARD.encode(format!("{};{cluster}", joined(addresses)));
    let mut out = format!("{}={value}; HttpOnly", cookie.name);
    if !cookie.path.is_empty() {
        out.push_str(&format!("; Path={}", cookie.path));
    }
    if let Some(ttl) = cookie.ttl {
        out.push_str(&format!("; Max-Age={}", ttl.as_secs()));
    }
    out
}

/// One call under a stateful session filter (gRFC A55, A60), sans-IO: what
/// it asks the picker for, and the cookie its response sets. A call filter
/// makes one when the call starts and asks it again when the response
/// headers arrive.
#[derive(Debug, Clone)]
pub struct SessionCall {
    cookie: SessionCookie,
    cluster: String,
    session: Option<Session>,
}

impl SessionCall {
    /// A call routed to `cluster` whose request has these `cookie` header
    /// values.
    pub fn start<'a>(
        cookie: &SessionCookie,
        cluster: &str,
        cookies: impl IntoIterator<Item = &'a str>,
    ) -> Self {
        SessionCall {
            cookie: cookie.clone(),
            cluster: cluster.to_owned(),
            session: from_request(cookies, &cookie.name),
        }
    }

    /// The session the request's cookie names, when it applies to this
    /// call: its cluster is the call's, or it names none (gRFC A55
    /// cookies).
    fn applying(&self) -> Option<&Session> {
        self.session
            .as_ref()
            .filter(|s| s.cluster.is_empty() || s.cluster == self.cluster)
    }

    /// The host the picker should send the call to, if the session names
    /// one: the [`OverrideHost`] pick attribute, with the endpoint's
    /// addresses comma-separated.
    pub fn override_host(&self) -> Option<OverrideHost> {
        self.applying().map(|s| OverrideHost(joined(&s.addresses)))
    }

    /// The `set-cookie` value of a response from the endpoint with
    /// addresses `served_by`: `None` when the request's cookie already
    /// names those addresses in this cluster.
    pub fn set_cookie(&self, served_by: &[SocketAddr]) -> Option<String> {
        let current = self
            .session
            .as_ref()
            .is_some_and(|s| s.addresses == served_by && s.cluster == self.cluster);
        (!current).then(|| set_cookie(&self.cookie, served_by, &self.cluster))
    }
}

/// Where the picker sent a call: the `xds_override_host_experimental`
/// picker writes the addresses of the endpoint it picks into this request
/// extension, and the session filter reads them when the response arrives.
/// With retries or hedging, the last pick wins.
#[derive(Debug, Clone, Default)]
pub struct PickedHost(Arc<Mutex<Option<Vec<SocketAddr>>>>);

impl PickedHost {
    /// Records the picked endpoint's addresses.
    pub fn set(&self, addresses: &[SocketAddr]) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Some(addresses.to_vec());
    }

    /// The addresses of the endpoint picked last, if any.
    pub fn get(&self) -> Option<Vec<SocketAddr>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

/// The stateful session filter (gRFC A55, A60) as a channel call filter:
/// a call whose `cookie` names an endpoint of its cluster asks the picker
/// for it ([`OverrideHost`]), and a response from another endpoint gets a
/// `set-cookie` header naming the one that served it.
#[derive(Debug, Clone)]
pub struct SessionFilter {
    cookie: SessionCookie,
    cluster: String,
}

impl SessionFilter {
    /// The filter of calls routed to `cluster`, with `cookie`'s settings.
    pub fn new(cookie: SessionCookie, cluster: &str) -> Self {
        SessionFilter {
            cookie,
            cluster: cluster.to_owned(),
        }
    }
}

impl RouteFilter for SessionFilter {
    fn new_call(&self, _path: &str) -> Box<dyn RouteFilterCall> {
        Box::new(SessionFilterCall {
            filter: self.clone(),
            call: None,
            picked: PickedHost::default(),
        })
    }
}

struct SessionFilterCall {
    filter: SessionFilter,
    call: Option<SessionCall>,
    picked: PickedHost,
}

impl RouteFilterCall for SessionFilterCall {
    fn start(&mut self, request: &mut FilterRequest<'_>) -> FilterStart {
        let cookies = request
            .metadata
            .get_all("cookie")
            .iter()
            .filter_map(|v| v.to_str().ok());
        let call = SessionCall::start(&self.filter.cookie, &self.filter.cluster, cookies);
        if let Some(host) = call.override_host() {
            request.extensions.insert(host);
        }
        request.extensions.insert(self.picked.clone());
        self.call = Some(call);
        FilterStart::proceed()
    }

    fn on_response_headers(&mut self, headers: &mut MetadataMap) -> Result<(), Status> {
        let set = self
            .call
            .as_ref()
            .zip(self.picked.get())
            .and_then(|(call, served_by)| call.set_cookie(&served_by));
        if let Some(value) = set.and_then(|v| v.parse().ok()) {
            headers.append("set-cookie", value);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod call_tests;

#[cfg(test)]
mod filter_tests;

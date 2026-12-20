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
use grpc_compio::client::lb::OverrideHost;
use grpc_compio::client::{FilterRequest, FilterStart, RouteFilter, RouteFilterCall};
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
mod tests {
    use std::time::Duration;

    use super::*;

    fn cookie() -> SessionCookie {
        SessionCookie {
            name: "grpc-session".into(),
            path: "/".into(),
            ttl: Some(Duration::from_secs(60)),
        }
    }

    #[test]
    fn round_trip() {
        let addr: SocketAddr = "10.0.0.1:8080".parse().unwrap();
        let set = set_cookie(&cookie(), &[addr], "c1");
        assert!(set.starts_with("grpc-session="), "{set}");
        assert!(
            set.contains("; HttpOnly") && set.contains("; Path=/") && set.contains("; Max-Age=60")
        );
        let value = set.split(';').next().unwrap();
        let s = from_request(["other=1", value], "grpc-session").unwrap();
        assert_eq!(s.addresses, [addr]);
        assert_eq!(s.cluster, "c1");

        // IPv6, several cookies in one header, a quoted value.
        let addr6: SocketAddr = "[::1]:1".parse().unwrap();
        let v = STANDARD.encode(format!("{addr6};c2"));
        let s = from_request(
            [format!("a=b; grpc-session=\"{v}\"").as_str()],
            "grpc-session",
        )
        .unwrap();
        assert_eq!((s.addresses, s.cluster.as_str()), (vec![addr6], "c2"));
    }

    #[test]
    fn without_cluster_or_malformed() {
        let v = STANDARD.encode("10.0.0.1:80");
        let s = from_request([format!("grpc-session={v}").as_str()], "grpc-session").unwrap();
        assert_eq!(s.cluster, "");
        assert_eq!(from_request(["grpc-session=!!!"], "grpc-session"), None);
        let bad = STANDARD.encode("not-an-address;c");
        assert_eq!(
            from_request([format!("grpc-session={bad}").as_str()], "grpc-session"),
            None
        );
        let half = STANDARD.encode("10.0.0.1:80,nope;c");
        assert_eq!(
            from_request([format!("grpc-session={half}").as_str()], "grpc-session"),
            None
        );
        assert_eq!(from_request(["x=1"], "grpc-session"), None);
    }

    #[test]
    fn every_address_of_the_endpoint_is_in_the_cookie() {
        // gRFC A61: a comma-separated list, the one used first.
        let addrs: Vec<SocketAddr> =
            vec!["10.0.0.1:80".parse().unwrap(), "[::1]:80".parse().unwrap()];
        let set = set_cookie(&cookie(), &addrs, "c");
        let value = set.split(';').next().unwrap();
        let encoded = value.strip_prefix("grpc-session=").unwrap();
        let text = String::from_utf8(STANDARD.decode(encoded).unwrap()).unwrap();
        assert_eq!(text, "10.0.0.1:80,[::1]:80;c");
        let s = from_request([value], "grpc-session").unwrap();
        assert_eq!(s.addresses, addrs);
    }

    /// A cookie without a path or a TTL sets neither attribute.
    #[test]
    fn set_cookie_without_path_or_ttl() {
        let bare = SessionCookie {
            name: "s".into(),
            path: String::new(),
            ttl: None,
        };
        let set = set_cookie(&bare, &["10.0.0.1:80".parse().unwrap()], "c");
        assert_eq!(
            set,
            format!("s={}; HttpOnly", STANDARD.encode("10.0.0.1:80;c"))
        );
    }

    /// A cookie header pair without `=` is skipped, not the whole header.
    #[test]
    fn skips_a_pair_without_a_value() {
        let v = STANDARD.encode("10.0.0.1:80;c");
        let s = from_request([format!("flag; grpc-session={v}").as_str()], "grpc-session").unwrap();
        assert_eq!(s.cluster, "c");
    }
}

#[cfg(test)]
mod call_tests {
    use std::time::Duration;

    use super::*;

    fn cookie() -> SessionCookie {
        SessionCookie {
            name: "grpc-session".into(),
            path: "/".into(),
            ttl: Some(Duration::from_secs(60)),
        }
    }

    fn header(addr: &str, cluster: Option<&str>) -> String {
        let text = match cluster {
            Some(c) => format!("{addr};{c}"),
            None => addr.to_owned(),
        };
        format!("grpc-session={}", STANDARD.encode(text))
    }

    const A: &str = "10.0.0.1:80";
    const B: &str = "10.0.0.2:80";

    #[test]
    fn a_first_call_has_no_host_and_sets_a_cookie() {
        let call = SessionCall::start(&cookie(), "c1", []);
        assert_eq!(call.override_host(), None);
        let set = call.set_cookie(&[A.parse().unwrap()]).unwrap();
        let value = set.split(';').next().unwrap();
        let next = SessionCall::start(&cookie(), "c1", [value]);
        assert_eq!(next.override_host(), Some(OverrideHost(A.into())));
        // The same endpoint answers: no new cookie.
        assert_eq!(next.set_cookie(&[A.parse().unwrap()]), None);
    }

    #[test]
    fn another_endpoint_answering_moves_the_session() {
        let h = header(A, Some("c1"));
        let call = SessionCall::start(&cookie(), "c1", [h.as_str()]);
        assert_eq!(call.override_host(), Some(OverrideHost(A.into())));
        let set = call.set_cookie(&[B.parse().unwrap()]).unwrap();
        let moved = SessionCall::start(&cookie(), "c1", [set.split(';').next().unwrap()]);
        assert_eq!(moved.override_host(), Some(OverrideHost(B.into())));
    }

    #[test]
    fn a_cookie_of_another_cluster_is_ignored_and_replaced() {
        let h = header(A, Some("c2"));
        let call = SessionCall::start(&cookie(), "c1", [h.as_str()]);
        assert_eq!(call.override_host(), None);
        let set = call.set_cookie(&[A.parse().unwrap()]).unwrap();
        let s = from_request([set.split(';').next().unwrap()], "grpc-session").unwrap();
        assert_eq!(s.cluster, "c1");
    }

    #[test]
    fn a_cookie_without_a_cluster_still_applies_and_gains_one() {
        let h = header(A, None);
        let call = SessionCall::start(&cookie(), "c1", [h.as_str()]);
        assert_eq!(call.override_host(), Some(OverrideHost(A.into())));
        // Rewritten with the cluster (gRFC A60).
        assert!(call.set_cookie(&[A.parse().unwrap()]).is_some());
    }

    #[test]
    fn an_endpoint_with_two_addresses_keeps_its_session_when_one_goes() {
        let both: Vec<SocketAddr> = vec![A.parse().unwrap(), B.parse().unwrap()];
        let h = header(&format!("{A},{B}"), Some("c1"));
        let call = SessionCall::start(&cookie(), "c1", [h.as_str()]);
        assert_eq!(call.override_host(), Some(OverrideHost(format!("{A},{B}"))));
        assert_eq!(call.set_cookie(&both), None);
        // B left the endpoint: the picker still finds it at A, and the
        // cookie is rewritten with what is left.
        let set = call.set_cookie(&both[..1]).unwrap();
        let s = from_request([set.split(';').next().unwrap()], "grpc-session").unwrap();
        assert_eq!(s.addresses, &both[..1]);
    }
}

#[cfg(test)]
mod filter_tests {
    use std::time::Duration;

    use grpc_compio::metadata::MetadataValue;

    use super::*;

    const A: &str = "10.0.0.1:80";
    const B: &str = "10.0.0.2:80";

    fn filter() -> SessionFilter {
        SessionFilter::new(
            SessionCookie {
                name: "grpc-session".into(),
                path: "/".into(),
                ttl: Some(Duration::from_secs(60)),
            },
            "c1",
        )
    }

    /// Starts a call with `cookie`, lets the picker "pick" `served_by`, and
    /// returns its override host and the response's `set-cookie`.
    fn run(cookie: Option<&str>, served_by: &str) -> (Option<OverrideHost>, Option<String>) {
        let mut call = filter().new_call("/a.B/C");
        let mut md = MetadataMap::new();
        md.insert("cookie", MetadataValue::from_static("other=1"));
        if let Some(c) = cookie {
            md.append("cookie", MetadataValue::try_from(c).unwrap());
        }
        let mut ext = http::Extensions::new();
        let start = call.start(&mut FilterRequest::new("/a.B/C", &mut md, &mut ext));
        assert!(start.outcome().is_ok());
        let host = ext.get::<OverrideHost>().cloned();
        ext.get::<PickedHost>()
            .expect("a slot for the picker")
            .set(&[served_by.parse().unwrap()]);
        let mut headers = MetadataMap::new();
        call.on_response_headers(&mut headers).unwrap();
        let set = headers
            .get("set-cookie")
            .map(|v| v.to_str().unwrap().to_owned());
        (host, set)
    }

    #[test]
    fn sets_then_reuses_the_cookie() {
        let (host, set) = run(None, A);
        assert_eq!(host, None);
        let set = set.expect("a new session's cookie");
        let cookie = set.split(';').next().unwrap();
        // The cookie overrides the host, and the same endpoint sets none.
        assert_eq!(run(Some(cookie), A), (Some(OverrideHost(A.into())), None));
        // Served elsewhere (its endpoint went away): the session moves.
        let (host, moved) = run(Some(cookie), B);
        assert_eq!(host, Some(OverrideHost(A.into())));
        let moved = moved.expect("a moved session's cookie");
        let s = from_request([moved.split(';').next().unwrap()], "grpc-session").unwrap();
        assert_eq!(
            (s.addresses, s.cluster.as_str()),
            (vec![B.parse().unwrap()], "c1")
        );
    }
}

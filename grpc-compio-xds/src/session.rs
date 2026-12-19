//! Stateful session cookies (gRFC A55, with the cluster from gRFC A60).
//!
//! The session cookie holds `<ip:port>;<cluster>`, base64-encoded. A call
//! that carries it goes back to that endpoint (through the
//! `xds_override_host_experimental` policy) as long as the call routes to
//! the same cluster; a response from another endpoint sets a new cookie.

use std::net::SocketAddr;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;

use crate::resource::filter::SessionCookie;

/// The endpoint and cluster a session cookie names.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Session {
    /// The endpoint's address.
    pub address: SocketAddr,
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
            let (addr, cluster) = match text.split_once(';') {
                Some((a, c)) => (a, c),
                None => (text.as_str(), ""),
            };
            return Some(Session {
                address: addr.parse().ok()?,
                cluster: cluster.to_owned(),
            });
        }
    }
    None
}

/// The `set-cookie` header value that pins later calls to `address` in
/// `cluster`.
pub fn set_cookie(cookie: &SessionCookie, address: SocketAddr, cluster: &str) -> String {
    let value = STANDARD.encode(format!("{address};{cluster}"));
    let mut out = format!("{}={value}; HttpOnly", cookie.name);
    if !cookie.path.is_empty() {
        out.push_str(&format!("; Path={}", cookie.path));
    }
    if let Some(ttl) = cookie.ttl {
        out.push_str(&format!("; Max-Age={}", ttl.as_secs()));
    }
    out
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
        let set = set_cookie(&cookie(), addr, "c1");
        assert!(set.starts_with("grpc-session="), "{set}");
        assert!(
            set.contains("; HttpOnly") && set.contains("; Path=/") && set.contains("; Max-Age=60")
        );
        let value = set.split(';').next().unwrap();
        let s = from_request(["other=1", value], "grpc-session").unwrap();
        assert_eq!(s.address, addr);
        assert_eq!(s.cluster, "c1");

        // IPv6, several cookies in one header, a quoted value.
        let addr6: SocketAddr = "[::1]:1".parse().unwrap();
        let v = STANDARD.encode(format!("{addr6};c2"));
        let s = from_request(
            [format!("a=b; grpc-session=\"{v}\"").as_str()],
            "grpc-session",
        )
        .unwrap();
        assert_eq!((s.address, s.cluster.as_str()), (addr6, "c2"));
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
        assert_eq!(from_request(["x=1"], "grpc-session"), None);
    }
}

//! Certificate provider instances of the bootstrap ([gRFC A29]), as
//! grpc-compio certificate providers, and the server TLS of a filter chain
//! built from them.
//!
//! The `file_watcher` plugin watches `certificate_file` and
//! `private_key_file` (an identity), `ca_certificate_file` (roots) and
//! `spiffe_trust_bundle_map_file` (a SPIFFE bundle map, gRFC A87, which
//! replaces the roots), looking again every `refresh_interval` (default 10
//! minutes).
//!
//! [gRFC A29]: https://github.com/grpc/proposal/blob/master/A29-xds-tls-security.md

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use grpc_compio::authz::StringMatch;
use grpc_compio::transport::{
    CertificateProvider, ClientTlsConfig, KeyMaterial, PemFileWatcher, SanMatchers,
    ServerTlsConfig, ServerTransportSecurity, SubjectAltNames, TransportSecurity,
};

use crate::bootstrap::Bootstrap;
use crate::server::listener::DownstreamTls;

/// The default time between looks at a `file_watcher`'s files.
const DEFAULT_REFRESH: Duration = Duration::from_secs(600);

/// The bootstrap's certificate provider instances, made when first used
/// and then shared.
pub(crate) struct Providers {
    bootstrap: Bootstrap,
    made: RefCell<HashMap<String, Arc<dyn CertificateProvider>>>,
}

impl Providers {
    pub(crate) fn new(bootstrap: Bootstrap) -> Self {
        Providers {
            bootstrap,
            made: RefCell::default(),
        }
    }

    /// The instance `name`.
    pub(crate) fn get(&self, name: &str) -> Result<Arc<dyn CertificateProvider>, String> {
        if let Some(made) = self.made.borrow().get(name) {
            return Ok(made.clone());
        }
        let config = self
            .bootstrap
            .certificate_providers
            .get(name)
            .ok_or_else(|| {
                format!("certificate provider instance {name:?} is not in the bootstrap")
            })?;
        if config.plugin_name != "file_watcher" {
            return Err(format!(
                "certificate provider plugin {:?} is not supported",
                config.plugin_name
            ));
        }
        let made: Arc<dyn CertificateProvider> = Arc::new(file_watcher(&config.config)?);
        self.made.borrow_mut().insert(name.to_owned(), made.clone());
        Ok(made)
    }

    /// The server TLS of a filter chain.
    pub(crate) fn server_tls(
        &self,
        tls: &DownstreamTls,
    ) -> Result<ServerTransportSecurity, String> {
        let identity = self.get(&tls.identity.instance_name)?;
        let roots = tls
            .client_roots
            .as_ref()
            .map(|r| self.get(&r.instance_name))
            .transpose()?;
        let combined = Arc::new(Combined {
            identity: Some(identity),
            roots,
            last: Mutex::new(None),
        });
        let config = ServerTlsConfig::new()
            .certificate_provider(combined)
            .client_auth_optional(!tls.require_client_certificate);
        ServerTransportSecurity::new(config).map_err(|e| e.to_string())
    }
}

impl Providers {
    /// The client TLS of a cluster (gRFC A29): the roots and optional
    /// identity from the bootstrap's providers, and the server's
    /// certificate checked by the SAN matchers instead of the host name.
    ///
    /// `sni` is the SNI to send (gRFC A101, see [`sni_for`]); with
    /// `auto_sni_san_validation` the certificate needs a DNS SAN matching
    /// it instead. Without one, no SNI is sent, unless
    /// `channel_authority_sni` (the revert switch
    /// `GRPC_USE_CHANNEL_AUTHORITY_IF_NO_SNI_APPLICABLE`) sends the channel's
    /// host as before; that host is never checked.
    pub(crate) fn client_tls(
        &self,
        tls: &crate::resource::cluster::UpstreamTls,
        sni: Option<&str>,
        channel_authority_sni: bool,
    ) -> Result<TransportSecurity, String> {
        use crate::resource::cluster::RootCerts;
        // System roots are gRPC's default roots (the OS trust store, unless
        // GRPC_DEFAULT_SSL_ROOTS_FILE_PATH names others), as in gRPC C++. A
        // provider's roots are the only ones: never the defaults, even while
        // it has none.
        let (roots, system) = match &tls.roots {
            RootCerts::Provider(p) => (Some(self.get(&p.instance_name)?), false),
            RootCerts::System => (None, true),
        };
        let identity = tls
            .identity
            .as_ref()
            .map(|i| self.get(&i.instance_name))
            .transpose()?;
        let combined = Arc::new(Combined {
            identity,
            roots,
            last: Mutex::new(None),
        });
        let matchers = SanMatchers::new(tls.san_matchers.iter().map(san_matcher));
        let config = ClientTlsConfig::new()
            .certificate_provider(combined)
            .default_roots(system);
        // With auto_sni_san_validation but no SNI sent, the SAN matchers
        // apply, as gRFC A101 says. gRPC C++ master (xds_credentials.cc,
        // XdsCertificateVerifier) matches against an empty SNI instead,
        // which rejects every certificate.
        let config = match sni {
            Some(sni) if tls.auto_sni_san_validation => config
                .domain_name(sni)
                .server_name_check(SniCheck(sni.to_owned())),
            Some(sni) => config.domain_name(sni).server_name_check(matchers),
            None => config
                .server_name_check(matchers)
                .send_sni(channel_authority_sni),
        };
        TransportSecurity::new(config).map_err(|e| e.to_string())
    }
}

/// The SNI an endpoint with `hostname` (empty if none) sends (gRFC A101):
/// the hostname without its port with `auto_host_sni`, else the cluster's
/// `sni`, else none.
pub(crate) fn sni_for<'a>(
    tls: &'a crate::resource::cluster::UpstreamTls,
    hostname: &'a str,
) -> Option<&'a str> {
    if tls.auto_host_sni && !hostname.is_empty() {
        return Some(host_of(hostname));
    }
    (!tls.sni.is_empty()).then_some(tls.sni.as_str())
}

/// The host of `host:port`, `[v6]:port` or a bare host, as gRPC C++'s
/// `SplitHostPort`.
fn host_of(hostname: &str) -> &str {
    if let Some(rest) = hostname.strip_prefix('[')
        && let Some((host, _)) = rest.split_once(']')
    {
        return host;
    }
    match hostname.split_once(':') {
        Some((host, port)) if !port.contains(':') => host,
        _ => hostname,
    }
}

/// gRFC A101's SAN check against the SNI sent: a DNS SAN equal to it,
/// ignoring case, or a wildcard (`*.example.com`) standing for its first
/// label, as gRPC C++ checks it.
#[derive(Debug)]
struct SniCheck(String);

impl grpc_compio::transport::ServerNameCheck for SniCheck {
    fn check(&self, names: &SubjectAltNames) -> bool {
        names.dns_names().iter().any(|dns| {
            dns.eq_ignore_ascii_case(&self.0)
                || dns.strip_prefix('*').is_some_and(|suffix| {
                    suffix.starts_with('.')
                        && self.0.len() > suffix.len()
                        && self.0.is_char_boundary(self.0.len() - suffix.len())
                        && {
                            let (label, rest) = self.0.split_at(self.0.len() - suffix.len());
                            rest.eq_ignore_ascii_case(suffix) && !label.contains('.')
                        }
                })
        })
    }
}

/// An xDS string matcher as a SAN matcher: exact ones stay exact, so they
/// match wildcard DNS names.
fn san_matcher(m: &crate::resource::matcher::StringMatcher) -> StringMatch {
    use crate::resource::matcher::StringMatch as M;
    let matcher = match &m.pattern {
        M::Exact(s) => StringMatch::exact(s.clone()),
        M::Prefix(s) => StringMatch::prefix(s.clone()),
        M::Suffix(s) => StringMatch::suffix(s.clone()),
        M::Contains(s) => StringMatch::contains(s.clone()),
        M::Regex(r) => {
            let r = r.clone();
            return StringMatch::custom(move |s| r.is_match(s));
        }
    };
    matcher.ignore_case(m.ignore_case)
}

/// A `file_watcher` config: the files and the refresh interval.
fn file_watcher(config: &serde_json::Value) -> Result<PemFileWatcher, String> {
    let file = |key: &str| config.get(key).and_then(|v| v.as_str());
    let mut builder = PemFileWatcher::builder();
    match (file("certificate_file"), file("private_key_file")) {
        (Some(cert), Some(key)) => builder = builder.identity(cert, key),
        (None, None) => {}
        _ => return Err("file_watcher needs both certificate_file and private_key_file".into()),
    }
    if let Some(ca) = file("ca_certificate_file") {
        builder = builder.roots(ca);
    }
    if let Some(map) = file("spiffe_trust_bundle_map_file") {
        builder = builder.spiffe_bundle_map(map);
    }
    let interval = match config.get("refresh_interval") {
        None => DEFAULT_REFRESH,
        Some(v) => v
            .as_str()
            .and_then(parse_duration)
            .ok_or_else(|| format!("invalid refresh_interval {v}"))?,
    };
    builder
        .refresh_interval(interval)
        .build()
        .map_err(|e| e.to_string())
}

/// A JSON protobuf duration such as `600s` or `1.5s`.
pub(crate) fn parse_duration(s: &str) -> Option<Duration> {
    let secs: f64 = s.strip_suffix('s')?.parse().ok()?;
    (secs.is_finite() && secs >= 0.0).then(|| Duration::from_secs_f64(secs))
}

/// The identity of one provider with the roots of another.
struct Combined {
    identity: Option<Arc<dyn CertificateProvider>>,
    roots: Option<Arc<dyn CertificateProvider>>,
    /// The parts the last answer was made of, and the answer: the same
    /// `Arc` while neither part changes.
    last: Mutex<Option<Last>>,
}

type Last = (
    Option<Arc<KeyMaterial>>,
    Option<Arc<KeyMaterial>>,
    Arc<KeyMaterial>,
);

fn same(a: &Option<Arc<KeyMaterial>>, b: &Option<Arc<KeyMaterial>>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}

impl CertificateProvider for Combined {
    fn material(&self) -> Arc<KeyMaterial> {
        let identity = self.identity.as_ref().map(|i| i.material());
        let roots = self.roots.as_ref().map(|r| r.material());
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((i, r, combined)) = &*last
            && same(i, &identity)
            && same(r, &roots)
        {
            return combined.clone();
        }
        let mut material = KeyMaterial::new();
        if let Some(id) = identity.as_ref().and_then(|i| i.identity()) {
            material = material.with_identity(id.clone());
        }
        if let Some(ca) = roots.as_ref().and_then(|r| r.roots()) {
            material = material.with_roots(ca.clone());
        }
        let combined = Arc::new(material);
        *last = Some((identity, roots, combined.clone()));
        combined
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration("600s"), Some(Duration::from_secs(600)));
        assert_eq!(parse_duration("1.5s"), Some(Duration::from_millis(1500)));
        assert_eq!(parse_duration("10"), None);
        assert_eq!(parse_duration("-1s"), None);
    }

    #[test]
    fn instances_must_exist_and_be_file_watchers() {
        let bootstrap = Bootstrap::from_json(
            r#"{
                "xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}],
                "node": {"id": "n"},
                "certificate_providers": {
                    "other": {"plugin_name": "meshca", "config": {}},
                    "half": {"plugin_name": "file_watcher", "config": {"certificate_file": "/c"}},
                    "missing": {"plugin_name": "file_watcher", "config": {"ca_certificate_file": "/no/such/file"}},
                    "spiffe": {"plugin_name": "file_watcher", "config": {"spiffe_trust_bundle_map_file": "/no/such/bundle.json"}}
                }
            }"#,
        )
        .unwrap();
        let providers = Providers::new(bootstrap);
        let err = |name: &str| providers.get(name).err().unwrap();
        assert!(err("nope").contains("not in the bootstrap"));
        assert!(err("other").contains("not supported"));
        assert!(err("half").contains("both"));
        assert!(err("missing").contains("/no/such/file"));
        assert!(err("spiffe").contains("/no/such/bundle.json"));
    }

    /// A bootstrap whose `roots` instance watches a real CA file, and the
    /// file, removed by the caller.
    fn roots_bootstrap(test: &str) -> (Bootstrap, std::path::PathBuf) {
        let ca = rcgen::generate_simple_self_signed(vec!["ca".to_owned()]).unwrap();
        let path = std::env::temp_dir().join(format!(
            "grpc-compio-xds-certs-{}-{test}.pem",
            std::process::id()
        ));
        grpc_compio::rt::on_the_real_disk(|| std::fs::write(&path, ca.cert.pem())).unwrap();
        let bootstrap = Bootstrap::from_json(&format!(
            r#"{{
                "xds_servers": [{{"server_uri": "x", "channel_creds": [{{"type": "insecure"}}]}}],
                "certificate_providers": {{
                    "roots": {{"plugin_name": "file_watcher", "config": {{"ca_certificate_file": {:?}}}}}
                }}
            }}"#,
            path.display().to_string()
        ))
        .unwrap();
        (bootstrap, path)
    }

    fn instance(name: &str) -> crate::resource::cluster::CertificateProviderInstance {
        crate::resource::cluster::CertificateProviderInstance {
            instance_name: name.to_owned(),
            certificate_name: String::new(),
        }
    }

    /// A server TLS whose client roots name an unknown instance fails.
    #[test]
    fn server_tls_rejects_unknown_client_roots() {
        let (bootstrap, path) = roots_bootstrap("server");
        let providers = Providers::new(bootstrap);
        let tls = DownstreamTls {
            identity: instance("roots"),
            client_roots: Some(instance("nope")),
            require_client_certificate: true,
        };
        let err = providers.server_tls(&tls).err().unwrap();
        grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&path)).unwrap();
        assert!(err.contains("\"nope\" is not in the bootstrap"), "{err}");
    }

    /// A client TLS whose identity names an unknown instance fails.
    #[test]
    fn client_tls_rejects_unknown_identity() {
        use crate::resource::cluster::{RootCerts, UpstreamTls};
        let (bootstrap, path) = roots_bootstrap("client");
        let providers = Providers::new(bootstrap);
        let tls = UpstreamTls {
            roots: RootCerts::Provider(instance("roots")),
            identity: Some(instance("nope")),
            san_matchers: Vec::new(),
            sni: String::new(),
            auto_host_sni: false,
            auto_sni_san_validation: false,
        };
        let err = providers.client_tls(&tls, None, false).err().unwrap();
        grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&path)).unwrap();
        assert!(err.contains("\"nope\" is not in the bootstrap"), "{err}");
    }

    /// Each xDS string matcher kind becomes the same SAN matcher.
    #[test]
    fn san_matchers_keep_their_kind() {
        use crate::resource::matcher::{Regex, StringMatch as M, StringMatcher};
        let cases: Vec<(M, bool, &str, &str)> = vec![
            (
                M::Prefix("spiffe://".into()),
                false,
                "spiffe://td",
                "http://td",
            ),
            (
                M::Suffix(".example".into()),
                true,
                "a.EXAMPLE",
                "a.example.com",
            ),
            (M::Contains("mid".into()), false, "a-mid-b", "a-b"),
            (M::Regex(Regex::new("a+b").unwrap()), false, "aab", "aabc"),
        ];
        for (pattern, ignore_case, yes, no) in cases {
            let m = san_matcher(&StringMatcher {
                pattern,
                ignore_case,
            });
            assert!(m.matches(yes), "{yes}");
            assert!(!m.matches(no), "{no}");
        }
    }

    /// Key material present on one side only is not the same.
    #[test]
    fn material_on_one_side_differs() {
        let m = Some(Arc::new(KeyMaterial::new()));
        assert!(!same(&m, &None));
        assert!(!same(&None, &m));
        assert!(same(&m, &m.clone()));
        assert!(same(&None, &None));
    }

    /// A refresh interval that is not a duration string is rejected.
    #[test]
    fn rejects_an_invalid_refresh_interval() {
        for v in [serde_json::json!("10"), serde_json::json!(5)] {
            let err = file_watcher(&serde_json::json!({ "refresh_interval": v }))
                .err()
                .unwrap();
            assert_eq!(err, format!("invalid refresh_interval {v}"));
        }
    }

    #[test]
    fn sni_follows_a101s_order() {
        use crate::resource::cluster::UpstreamTls;
        let tls = |sni: &str, auto_host_sni| UpstreamTls {
            roots: crate::resource::cluster::RootCerts::System,
            identity: None,
            san_matchers: vec![],
            sni: sni.into(),
            auto_host_sni,
            auto_sni_san_validation: false,
        };
        assert_eq!(sni_for(&tls("s", true), "h.example:443"), Some("h.example"));
        assert_eq!(sni_for(&tls("s", true), ""), Some("s"));
        assert_eq!(sni_for(&tls("s", false), "h.example:443"), Some("s"));
        assert_eq!(sni_for(&tls("", true), ""), None);
        assert_eq!(sni_for(&tls("", false), "h"), None);
        for (hostname, host) in [
            ("h.example:443", "h.example"),
            ("h.example", "h.example"),
            ("[::1]:443", "::1"),
            ("[::1]", "::1"),
            ("::1", "::1"),
            ("[bad", "[bad"),
        ] {
            assert_eq!(host_of(hostname), host, "{hostname}");
        }
    }
}

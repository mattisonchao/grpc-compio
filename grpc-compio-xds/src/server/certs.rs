//! Certificate provider instances of the bootstrap ([gRFC A29]), as
//! grpc-compio certificate providers, and the server TLS of a filter chain
//! built from them.
//!
//! The `file_watcher` plugin watches `certificate_file` and
//! `private_key_file` (an identity) and `ca_certificate_file` (roots),
//! looking again every `refresh_interval` (default 10 minutes).
//!
//! [gRFC A29]: https://github.com/grpc/proposal/blob/master/A29-xds-tls-security.md

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use grpc_compio::transport::{
    CertificateProvider, KeyMaterial, PemFileWatcher, ServerTlsConfig, ServerTransportSecurity,
};

use super::listener::DownstreamTls;
use crate::bootstrap::Bootstrap;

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
            identity,
            roots,
            last: Mutex::new(None),
        });
        let config = ServerTlsConfig::new()
            .certificate_provider(combined)
            .client_auth_optional(!tls.require_client_certificate);
        ServerTransportSecurity::new(config).map_err(|e| e.to_string())
    }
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
fn parse_duration(s: &str) -> Option<Duration> {
    let secs: f64 = s.strip_suffix('s')?.parse().ok()?;
    (secs.is_finite() && secs >= 0.0).then(|| Duration::from_secs_f64(secs))
}

/// The identity of one provider with the roots of another.
struct Combined {
    identity: Arc<dyn CertificateProvider>,
    roots: Option<Arc<dyn CertificateProvider>>,
    /// The parts the last answer was made of, and the answer: the same
    /// `Arc` while neither part changes.
    last: Mutex<Option<Last>>,
}

type Last = (Arc<KeyMaterial>, Option<Arc<KeyMaterial>>, Arc<KeyMaterial>);

impl CertificateProvider for Combined {
    fn material(&self) -> Arc<KeyMaterial> {
        let identity = self.identity.material();
        let roots = self.roots.as_ref().map(|r| r.material());
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((i, r, combined)) = &*last
            && Arc::ptr_eq(i, &identity)
            && match (r, &roots) {
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                (None, None) => true,
                _ => false,
            }
        {
            return combined.clone();
        }
        let mut material = KeyMaterial::new();
        if let Some(id) = identity.identity_ref() {
            material = material.identity(id.clone());
        }
        if let Some(ca) = roots.as_ref().and_then(|r| r.roots_ref()) {
            material = material.roots(ca.clone());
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
                    "missing": {"plugin_name": "file_watcher", "config": {"ca_certificate_file": "/no/such/file"}}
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
    }
}

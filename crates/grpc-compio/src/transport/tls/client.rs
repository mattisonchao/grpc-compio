//! A client's TLS settings, and the rustls config built from them.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use rustls::ClientConfig;
use rustls::KeyLog;
use rustls::RootCertStore;

use super::*;

/// TLS settings of a client, as tonic's.
///
/// ```
/// # use grpc_compio::transport::{Certificate, ClientTlsConfig};
/// # fn f(ca: &[u8]) {
/// let tls = ClientTlsConfig::new()
///     .ca_certificate(Certificate::from_pem(ca))
///     .domain_name("example.com");
/// # }
/// ```
///
/// # Trust roots
///
/// The client trusts the roots it is given:
/// [`ca_certificate`](Self::ca_certificate), [`with_native_roots`](Self::with_native_roots),
/// `with_webpki_roots` (the `tls-webpki-roots` feature) and a
/// [`certificate_provider`](Self::certificate_provider)'s roots. Given none,
/// it trusts gRPC's default roots, as gRPC C++ does: the first of
///
/// 1. the PEM file named by the `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH`
///    environment variable,
/// 2. the operating system's trust store, unless
///    `GRPC_NOT_USE_SYSTEM_SSL_ROOTS` is `true`,
/// 3. Mozilla's roots bundled by the `tls-webpki-roots` feature,
///
/// that has certificates, chosen once per process.
/// [`default_roots(false)`](Self::default_roots) turns this off: a client
/// given no roots then fails to build.
#[derive(Debug, Clone, Default)]
pub struct ClientTlsConfig {
    pub(super) domain_name: Option<String>,
    cas: Vec<Certificate>,
    pub(super) native_roots: bool,
    #[cfg(feature = "tls-webpki-roots")]
    webpki_roots: bool,
    /// `default_roots(false)`.
    no_default_roots: bool,
    key_log: Option<KeyLogTo>,
    identity: Option<Identity>,
    provider: Option<Provider>,
    pub(super) name_check: Option<NameCheck>,
    crls: Option<Crls>,
    spiffe: Option<SpiffeBundleMap>,
    pub(super) assume_http2: bool,
    rustls: Option<Arc<ClientConfig>>,
    /// `send_sni(false)`.
    no_sni: bool,
}

/// A server name check, in a config that is `Debug` and `Clone`.
#[derive(Clone)]
pub(super) struct NameCheck(Arc<dyn ServerNameCheck>);

impl fmt::Debug for NameCheck {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ServerNameCheck")
    }
}

impl ClientTlsConfig {
    /// Settings with no roots given yet: the client trusts the
    /// [default roots](Self#trust-roots) until it is given some.
    pub fn new() -> Self {
        Self::default()
    }

    /// Settings from a rustls config built elsewhere, for what the other
    /// settings can't say: protocol versions, cipher suites, a server
    /// certificate verifier of its own (one that skips verification, for
    /// tests), a client certificate resolver. Build it with the
    /// [`rustls`](crate::transport::rustls) this crate re-exports.
    ///
    /// grpc-compio uses a copy of `config` with only its ALPN list changed:
    /// `h2` (`h3` for HTTP/3) first, then the protocols `config` had. The
    /// server must still select gRPC's protocol, or the dial fails. (Or
    /// select none, with [`assume_http2`](Self::assume_http2).) The
    /// server name sent as SNI and checked by `config`'s verifier is
    /// [`domain_name`](Self::domain_name), else the endpoint's host. Peer
    /// certificates and the connection's security level are reported as with
    /// the other settings, and [`use_key_log`](Self::use_key_log) and
    /// [`key_log_path`](Self::key_log_path) still apply.
    ///
    /// It replaces [`ca_certificate`](Self::ca_certificate),
    /// [`with_native_roots`](Self::with_native_roots), `with_webpki_roots`, the
    /// default roots, [`identity`](Self::identity),
    /// [`certificate_provider`](Self::certificate_provider) and
    /// [`server_name_check`](Self::server_name_check): setting any of them
    /// too makes
    /// [`Endpoint::tls_config`](crate::client::Endpoint::tls_config) fail.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use grpc_compio::transport::rustls;
    /// use grpc_compio::transport::ClientTlsConfig;
    ///
    /// # fn f(roots: rustls::RootCertStore) {
    /// // ring, the provider grpc-compio uses (deprecated in rustls 0.23.48).
    /// #[allow(deprecated)]
    /// let provider = Arc::new(rustls::crypto::ring::default_provider());
    /// let config = rustls::ClientConfig::builder_with_provider(provider)
    ///     .with_protocol_versions(&[&rustls::version::TLS12, &rustls::version::TLS13])
    ///     .unwrap()
    ///     .with_root_certificates(roots)
    ///     .with_no_client_auth();
    /// let tls = ClientTlsConfig::from_rustls(Arc::new(config)).domain_name("example.com");
    /// # }
    /// ```
    pub fn from_rustls(config: Arc<ClientConfig>) -> Self {
        ClientTlsConfig {
            rustls: Some(config),
            ..Self::default()
        }
    }

    /// The name to verify the server's certificate against, and to send as
    /// SNI. Default: the endpoint's host.
    pub fn domain_name(mut self, domain_name: impl Into<String>) -> Self {
        self.domain_name = Some(domain_name.into());
        self
    }

    /// Whether to send the server name as SNI in the handshake. Default:
    /// true. The certificate is still checked against the name (or by the
    /// [`server_name_check`](Self::server_name_check)). xDS turns it off
    /// when no SNI applies (gRFC A101).
    pub fn send_sni(mut self, send: bool) -> Self {
        self.no_sni = !send;
        self
    }

    /// Trusts the CA certificates in `ca`. Call again to add more. The
    /// client then trusts only the roots it is given, not the
    /// [default roots](Self#trust-roots).
    pub fn ca_certificate(mut self, ca: Certificate) -> Self {
        self.cas.push(ca);
        self
    }

    /// The certificate and key the client presents, for mutual TLS.
    pub fn identity(mut self, identity: Identity) -> Self {
        self.identity = Some(identity);
        self
    }

    /// Also trusts the operating system's CA certificates (its trust store,
    /// as gRPC's system root certificates are). They are loaded once per
    /// process, the first time a config needs them.
    ///
    /// A trust store that can't be read or has no certificates adds none,
    /// with a warning; building the config fails with [`Error::Tls`] only
    /// when that leaves it no roots at all.
    /// tonic's name, so a no-argument method rather than a `bool`.
    pub fn with_native_roots(mut self) -> Self {
        self.native_roots = true;
        self
    }

    /// Also trusts every set of roots this build has: the operating
    /// system's ([`with_native_roots`](Self::with_native_roots)), and
    /// Mozilla's with the `tls-webpki-roots` feature
    /// ([`with_webpki_roots`](Self::with_webpki_roots)). As tonic's.
    pub fn with_enabled_roots(mut self) -> Self {
        self.native_roots = true;
        #[cfg(feature = "tls-webpki-roots")]
        {
            self.webpki_roots = true;
        }
        self
    }

    /// Also trusts Mozilla's root certificates, bundled into the binary by
    /// the `tls-webpki-roots` feature: for hosts without an OS trust store,
    /// such as minimal containers. They are as current as the
    /// `webpki-roots` crate the binary was built with.
    #[cfg(feature = "tls-webpki-roots")]
    pub fn with_webpki_roots(mut self) -> Self {
        self.webpki_roots = true;
        self
    }

    /// Whether a client given no roots trusts gRPC's
    /// [default roots](Self#trust-roots). Default `true`. With `false`, the
    /// client trusts only the roots it is given, and building it fails with
    /// [`Error::Tls`] when there are none (or, with a
    /// [`certificate_provider`](Self::certificate_provider), when the
    /// provider's material has none): for a client that must never fall
    /// back to public CAs.
    pub fn default_roots(mut self, enabled: bool) -> Self {
        self.no_default_roots = !enabled;
        self
    }

    /// Logs each connection's TLS secrets to the file the `SSLKEYLOGFILE`
    /// environment variable names, if it is set when the config is built:
    /// for decrypting captured traffic with Wireshark while debugging. Off by
    /// default. HTTP/3 connections are logged too.
    ///
    /// **Security:** anyone who can read the file can decrypt every
    /// connection it covers. Use it only while debugging, never in
    /// production. A file that can't be opened is skipped with a warning.
    pub fn use_key_log(mut self) -> Self {
        self.key_log = Some(KeyLogTo::Env);
        self
    }

    /// Logs each connection's TLS secrets to `path`, in the NSS key log
    /// format, as [`use_key_log`](Self::use_key_log) does with
    /// `SSLKEYLOGFILE`. The file is appended to and kept readable by its
    /// owner only (on Unix, an existing file open to others is made so).
    /// Building the config fails with [`Error::Tls`] if it can't
    /// be opened.
    ///
    /// **Security:** anyone who can read the file can decrypt every
    /// connection it covers. Use it only while debugging, never in
    /// production.
    pub fn key_log_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.key_log = Some(KeyLogTo::Path(path.into()));
        self
    }

    /// Takes CA certificates to trust (on top of
    /// [`ca_certificate`](Self::ca_certificate)'s) and the client's identity
    /// from `provider`, whose material can change at runtime: certificate
    /// reloading. New connections use the provider's current material, and
    /// connections already open keep what they were made with. An identity
    /// the provider leaves out comes from [`identity`](Self::identity).
    ///
    /// HTTP/3 connections use the material current when the endpoint is
    /// configured.
    pub fn certificate_provider(mut self, provider: Arc<dyn CertificateProvider>) -> Self {
        self.provider = Some(Provider(provider));
        self
    }

    /// Checks the server's certificate with `check` instead of against the
    /// host name (or [`domain_name`](Self::domain_name), which is then only
    /// sent as SNI). The chain must still lead to a trusted CA. For xDS's
    /// SAN matchers, use [`SanMatchers`].
    pub fn server_name_check(mut self, check: impl ServerNameCheck) -> Self {
        self.name_check = Some(NameCheck(Arc::new(check)));
        self
    }

    /// Treats a TLS connection whose server selected no protocol with ALPN
    /// as HTTP/2, as tonic's option of the same name: for servers, or load
    /// balancers that end TLS, that don't support ALPN. The client still
    /// offers `h2`, and a server that selects another protocol still fails
    /// the dial. Default off: the server must select `h2`, as in grpc-go and
    /// gRPC C++. HTTP/3 always negotiates `h3`.
    pub fn assume_http2(mut self, assume_http2: bool) -> Self {
        self.assume_http2 = assume_http2;
        self
    }

    /// Checks the server's certificate against the CRLs of `provider`
    /// (gRFC A69), which can change at runtime. As
    /// [`ServerTlsConfig::crl_provider`]: the whole chain is checked, a
    /// revoked certificate fails the dial, and a certificate whose issuer
    /// has no CRL passes (A69 fails open, as gRPC C++).
    pub fn crl_provider(mut self, provider: Arc<dyn CrlProvider>) -> Self {
        self.crls = Some(Crls(provider));
        self
    }

    /// Verifies the server's certificate by its SPIFFE ID against `map`
    /// (gRFC A87), in place of every other root: see [`SpiffeBundleMap`].
    /// The host name (or [`domain_name`](Self::domain_name)) is still
    /// checked against the certificate, as in gRPC C++; an SVID usually
    /// carries only its SPIFFE ID, so pair this with a
    /// [`server_name_check`](Self::server_name_check) that accepts it. A
    /// [`certificate_provider`](Self::certificate_provider) whose material
    /// has a bundle map replaces this one.
    pub fn spiffe_bundle_map(mut self, map: SpiffeBundleMap) -> Self {
        self.spiffe = Some(map);
        self
    }

    /// The settings for dialing `host`.
    pub(crate) fn build(&self, host: &str) -> Result<ClientTls, Error> {
        TransportSecurity::new(self.clone())?.for_host(host)
    }

    /// The rustls config, fixed or reloading.
    pub(super) fn source(&self) -> Result<Source<ClientConfig>, Error> {
        let key_log = self
            .key_log
            .as_ref()
            .map(KeyLogTo::open)
            .transpose()?
            .flatten();
        if let Some(config) = &self.rustls {
            if !self.cas.is_empty()
                || self.native_roots
                || self.webpki_roots()
                || self.no_default_roots
                || self.identity.is_some()
                || self.provider.is_some()
                || self.name_check.is_some()
                || self.crls.is_some()
                || self.spiffe.is_some()
            {
                return Err(tls_error(
                    "a rustls client config replaces ca_certificate, native_roots, \
                     with_webpki_roots, default_roots, identity, \
                     certificate_provider, server_name_check, crl_provider \
                     and spiffe_bundle_map",
                ));
            }
            let mut config = ClientConfig::clone(config);
            config.alpn_protocols = alpn_with(ALPN_H2, &config.alpn_protocols);
            if self.no_sni {
                config.enable_sni = false;
            }
            if let Some(key_log) = key_log {
                config.key_log = key_log;
            }
            return Ok(Source::Fixed(Arc::new(config)));
        }
        if self.provider.is_none() && self.crls.is_none() {
            return Ok(Source::Fixed(Arc::new(self.rustls(
                &KeyMaterial::default(),
                &[],
                key_log.as_ref(),
            )?)));
        }
        let settings = ClientTlsConfig {
            provider: None,
            crls: None,
            ..self.clone()
        };
        Ok(Source::Reloading(Arc::new(Reloading::new(
            self.provider.as_ref().map(|p| p.0.clone()),
            self.crls.as_ref().map(|c| c.0.clone()),
            move |material, crls| settings.rustls(material, crls, key_log.as_ref()),
        )?)))
    }

    /// The roots to trust: the configured roots and `more_roots` (or the
    /// default roots, given none).
    fn roots(&self, more_roots: Option<&Certificate>) -> Result<RootCertStore, Error> {
        let mut roots = RootCertStore::empty();
        for ca in self.cas.iter().chain(more_roots) {
            roots.roots.extend(ca.roots()?.roots);
        }
        // What was tried and gave nothing, for the error when no roots are
        // left.
        let mut tried = Vec::new();
        if self.native_roots {
            match native_roots() {
                Ok(certs) => {
                    for cert in certs {
                        // Certificates rustls can't use are skipped, as the
                        // OS would.
                        let _ = roots.add(cert.clone());
                    }
                }
                // Not an error while other roots are given: a minimal
                // container has no OS store, and its other roots still work.
                Err(error) => {
                    tracing::warn!(%error, "native_roots: no roots from the OS trust store");
                    tried.push(error.to_string());
                }
            }
        }
        #[cfg(feature = "tls-webpki-roots")]
        if self.webpki_roots {
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }
        let given = !self.cas.is_empty()
            || more_roots.is_some()
            || self.native_roots
            || self.webpki_roots();
        if !given && !self.no_default_roots {
            roots.extend(roots::default_roots()?.roots.iter().cloned());
        }
        if roots.is_empty() {
            if !given {
                tried.push("default roots are off".to_owned());
            // coverage: unreachable (untested: given roots that hold no usable certificate and report no reason (#185))
            } else if tried.is_empty() {
                tried.push("the given roots have no usable certificate".to_owned());
            }
            return Err(tls_error(format!(
                "no trust roots: {}; a client needs a CA certificate",
                tried.join("; ")
            )));
        }
        Ok(roots)
    }

    /// The rustls config with the provider's `material` (what it leaves out
    /// coming from these settings), checking the server against `crls`.
    fn rustls(
        &self,
        material: &KeyMaterial,
        crls: &[Crl],
        key_log: Option<&Arc<dyn KeyLog>>,
    ) -> Result<ClientConfig, Error> {
        let provider = provider();
        let verifier: Arc<dyn rustls::client::danger::ServerCertVerifier> =
            match material.spiffe_bundle_map().or(self.spiffe.as_ref()) {
                Some(map) => Arc::new(spiffe::SpiffeServerVerifier::new(
                    map,
                    crls,
                    provider.clone(),
                )?),
                None => server_verifier(
                    Arc::new(self.roots(material.roots())?),
                    crls,
                    provider.clone(),
                )?,
            };
        let verifier: Arc<dyn rustls::client::danger::ServerCertVerifier> = match &self.name_check {
            None => verifier,
            Some(NameCheck(check)) => {
                Arc::new(verify::NameCheckVerifier::new(verifier, check.clone()))
            }
        };
        let builder = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(tls_error)?
            .dangerous()
            .with_custom_certificate_verifier(verifier);
        let identity = material.identity().or(self.identity.as_ref());
        let mut config = match identity {
            None => builder.with_no_client_auth(),
            Some(identity) => {
                let (certs, key) = identity.parse()?;
                builder
                    .with_client_auth_cert(certs, key)
                    .map_err(tls_error)?
            }
        };
        config.alpn_protocols = vec![ALPN_H2.to_vec()];
        config.enable_sni = !self.no_sni;
        if let Some(key_log) = key_log {
            config.key_log = key_log.clone();
        }
        Ok(config)
    }
}

impl ClientTlsConfig {
    pub(super) fn webpki_roots(&self) -> bool {
        #[cfg(feature = "tls-webpki-roots")]
        {
            self.webpki_roots
        }
        #[cfg(not(feature = "tls-webpki-roots"))]
        {
            false
        }
    }
}

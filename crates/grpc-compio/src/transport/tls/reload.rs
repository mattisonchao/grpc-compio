//! Certificates that change while a server or client runs: the provider
//! trait, an in-memory store, and a provider that watches PEM files.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use rustls::sign::CertifiedKey;

use super::{Certificate, Error, Identity, provider, tls_error};
use crate::rt;

/// A certificate chain with its key, and the CA certificates to trust:
/// what a [`CertificateProvider`] hands out.
///
/// For a server, the identity is the certificate it presents, and the roots
/// verify client certificates (mutual TLS). For a client, the roots verify
/// the server, and the identity is presented for mutual TLS.
#[derive(Debug, Clone, Default)]
pub struct KeyMaterial {
    identity: Option<Identity>,
    roots: Option<Certificate>,
}

impl KeyMaterial {
    /// Material with neither identity nor roots.
    pub fn new() -> Self {
        Self::default()
    }

    /// This material with `identity`.
    pub fn with_identity(mut self, identity: Identity) -> Self {
        self.identity = Some(identity);
        self
    }

    /// This material with `roots`, the CA certificates to trust.
    pub fn with_roots(mut self, roots: Certificate) -> Self {
        self.roots = Some(roots);
        self
    }

    /// The identity, if any.
    pub fn identity(&self) -> Option<&Identity> {
        self.identity.as_ref()
    }

    /// The CA certificates, if any.
    pub fn roots(&self) -> Option<&Certificate> {
        self.roots.as_ref()
    }

    /// Checks that everything parses and the key belongs to the
    /// certificate.
    pub fn check(&self) -> Result<(), Error> {
        if let Some(identity) = &self.identity {
            let (certs, key) = identity.parse()?;
            CertifiedKey::from_der(certs, key, &provider())
                .map_err(|e| tls_error(format!("invalid identity: {e}")))?;
        }
        if let Some(roots) = &self.roots {
            roots.roots()?;
        }
        Ok(())
    }
}

/// Where a TLS config gets certificates that can change at runtime:
/// certificate reloading, as gRPC's "advanced TLS" providers.
///
/// Give one to
/// [`ServerTlsConfig::certificate_provider`](super::ServerTlsConfig::certificate_provider)
/// or
/// [`ClientTlsConfig::certificate_provider`](super::ClientTlsConfig::certificate_provider).
/// Each new handshake asks it for the current material; when it hands out
/// a different `Arc` than before, the config is rebuilt from it. New
/// connections then use the new certificates, and connections already open
/// keep theirs. Material that doesn't work (a key that isn't the
/// certificate's, a PEM that doesn't parse) is logged and skipped: the last
/// good material stays in use.
///
/// One provider serves every core, so it is `Send + Sync`. `material` runs
/// on the handshake path: keep it cheap, as [`CertificateStore`] and
/// [`PemFileWatcher`] do.
pub trait CertificateProvider: Send + Sync + 'static {
    /// The current material.
    fn material(&self) -> Arc<KeyMaterial>;
}

/// Key material the application replaces: a [`CertificateProvider`] for
/// certificates that come from somewhere other than files (a secret store,
/// an ACME client).
///
/// ```
/// # #[cfg(feature = "tls")] {
/// use std::sync::Arc;
/// use grpc_compio::transport::{CertificateStore, Identity, KeyMaterial, ServerTlsConfig};
///
/// # fn f(cert: &[u8], key: &[u8], new_cert: &[u8], new_key: &[u8])
/// #     -> Result<(), grpc_compio::transport::Error> {
/// let store = Arc::new(CertificateStore::new(
///     KeyMaterial::new().with_identity(Identity::from_pem(cert, key)),
/// )?);
/// let tls = ServerTlsConfig::new().certificate_provider(store.clone());
/// // Later, from any thread: new connections get the new certificate.
/// store.update(KeyMaterial::new().with_identity(Identity::from_pem(new_cert, new_key)))?;
/// # Ok(()) }
/// # }
/// ```
pub struct CertificateStore {
    current: RwLock<Arc<KeyMaterial>>,
}

impl fmt::Debug for CertificateStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CertificateStore").finish_non_exhaustive()
    }
}

impl CertificateStore {
    /// A store that starts with `material`.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] when the material doesn't parse, or the key isn't
    /// the certificate's.
    pub fn new(material: KeyMaterial) -> Result<Self, Error> {
        material.check()?;
        Ok(CertificateStore {
            current: RwLock::new(Arc::new(material)),
        })
    }

    /// Replaces the material: handshakes from now on use it.
    ///
    /// # Errors
    ///
    /// As [`new`](Self::new); the material in use is then kept.
    pub fn update(&self, material: KeyMaterial) -> Result<(), Error> {
        material.check()?;
        *self.current.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(material);
        Ok(())
    }
}

impl CertificateProvider for CertificateStore {
    fn material(&self) -> Arc<KeyMaterial> {
        self.current
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

/// Watches PEM files for a certificate chain, its key, and CA
/// certificates: a [`CertificateProvider`] that picks up certificates
/// rotated on disk (by cert-manager, a sidecar, a cron job).
///
/// It reads the files when built, and again at most once per refresh
/// interval, during a handshake: no thread, no timer. A change takes effect
/// when every file reads and the material checks out (see
/// [`KeyMaterial::check`]); a half-written rotation (a new certificate with
/// the old key) is skipped and retried at the next interval.
///
/// ```no_run
/// # #[cfg(feature = "tls")] {
/// use std::sync::Arc;
/// use std::time::Duration;
/// use grpc_compio::transport::{PemFileWatcher, ServerTlsConfig};
///
/// # fn f() -> Result<(), grpc_compio::transport::Error> {
/// let watcher = PemFileWatcher::builder()
///     .identity("/etc/tls/tls.crt", "/etc/tls/tls.key")
///     .roots("/etc/tls/ca.crt")
///     .refresh_interval(Duration::from_secs(60))
///     .build()?;
/// let tls = ServerTlsConfig::new().certificate_provider(Arc::new(watcher));
/// # Ok(()) }
/// # }
/// ```
pub struct PemFileWatcher {
    files: Files,
    interval: Duration,
    state: Mutex<WatchState>,
}

impl fmt::Debug for PemFileWatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PemFileWatcher")
            .field("files", &self.files)
            .field("interval", &self.interval)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Default)]
struct Files {
    identity: Option<(PathBuf, PathBuf)>,
    roots: Option<PathBuf>,
}

/// The bytes of the files, as last read.
#[derive(PartialEq, Eq)]
struct Contents {
    identity: Option<(Vec<u8>, Vec<u8>)>,
    roots: Option<Vec<u8>>,
}

struct WatchState {
    /// When the files were last looked at; `None` until the first
    /// handshake, which starts the clock.
    checked: Option<Instant>,
    read: Contents,
    current: Arc<KeyMaterial>,
}

/// Builds a [`PemFileWatcher`].
#[derive(Debug, Clone)]
pub struct PemFileWatcherBuilder {
    files: Files,
    interval: Duration,
}

impl PemFileWatcher {
    /// The default time between looks at the files: one hour.
    pub const DEFAULT_REFRESH_INTERVAL: Duration = Duration::from_secs(60 * 60);

    /// A builder with no files yet.
    pub fn builder() -> PemFileWatcherBuilder {
        PemFileWatcherBuilder {
            files: Files::default(),
            interval: Self::DEFAULT_REFRESH_INTERVAL,
        }
    }
}

impl PemFileWatcherBuilder {
    /// Watches a PEM certificate chain (leaf first) and its PEM private key.
    pub fn identity(mut self, cert: impl AsRef<Path>, key: impl AsRef<Path>) -> Self {
        self.files.identity = Some((cert.as_ref().to_owned(), key.as_ref().to_owned()));
        self
    }

    /// Watches a PEM file of CA certificates to trust.
    pub fn roots(mut self, roots: impl AsRef<Path>) -> Self {
        self.files.roots = Some(roots.as_ref().to_owned());
        self
    }

    /// How often, at most, to look at the files again. Default one hour.
    pub fn refresh_interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Reads the files for the first time.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] when a file can't be read, the material doesn't check
    /// out, or no file was named.
    pub fn build(self) -> Result<PemFileWatcher, Error> {
        if self.files.identity.is_none() && self.files.roots.is_none() {
            return Err(tls_error("a PEM file watcher needs an identity or roots"));
        }
        let read = read(&self.files)?;
        let material = material_of(&read);
        material.check()?;
        Ok(PemFileWatcher {
            files: self.files,
            interval: self.interval,
            state: Mutex::new(WatchState {
                checked: None,
                read,
                current: Arc::new(material),
            }),
        })
    }
}

fn read_file(path: &Path) -> Result<Vec<u8>, Error> {
    // Certificate files on the real disk, as an operator rotates them.
    crate::rt::on_the_real_disk(|| std::fs::read(path))
        .map_err(|e| tls_error(format!("read {}: {e}", path.display())))
}

fn read(files: &Files) -> Result<Contents, Error> {
    let identity = match &files.identity {
        None => None,
        Some((cert, key)) => Some((read_file(cert)?, read_file(key)?)),
    };
    let roots = match &files.roots {
        None => None,
        Some(roots) => Some(read_file(roots)?),
    };
    Ok(Contents { identity, roots })
}

fn material_of(read: &Contents) -> KeyMaterial {
    KeyMaterial {
        identity: read
            .identity
            .as_ref()
            .map(|(cert, key)| Identity::from_pem(cert, key)),
        roots: read.roots.as_ref().map(Certificate::from_pem),
    }
}

impl PemFileWatcher {
    /// Looks at the files again now, whatever the interval says. Returns
    /// whether the material changed.
    ///
    /// # Errors
    ///
    /// As [`PemFileWatcherBuilder::build`]; the material in use is then
    /// kept.
    pub fn refresh(&self) -> Result<bool, Error> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        self.reload(&mut state)
    }

    fn reload(&self, state: &mut WatchState) -> Result<bool, Error> {
        let read = read(&self.files)?;
        if read == state.read {
            return Ok(false);
        }
        let material = material_of(&read);
        material.check()?;
        state.read = read;
        state.current = Arc::new(material);
        Ok(true)
    }
}

impl CertificateProvider for PemFileWatcher {
    fn material(&self) -> Arc<KeyMaterial> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = rt::now();
        match state.checked {
            None => state.checked = Some(now),
            Some(checked) if now.saturating_duration_since(checked) >= self.interval => {
                state.checked = Some(now);
                match self.reload(&mut state) {
                    Ok(true) => tracing::info!(files = ?self.files, "reloaded TLS certificates"),
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(%error, "kept the TLS certificates in use");
                    }
                }
            }
            Some(_) => {}
        }
        state.current.clone()
    }
}

/// Builds a TLS config from key material.
type Build<C> = Box<dyn Fn(&KeyMaterial) -> Result<C, Error> + Send + Sync>;

/// A TLS config built from a provider's material, rebuilt when the
/// material changes.
pub(crate) struct Reloading<C> {
    provider: Arc<dyn CertificateProvider>,
    build: Build<C>,
    current: Mutex<(Arc<KeyMaterial>, Arc<C>)>,
}

impl<C> fmt::Debug for Reloading<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reloading").finish_non_exhaustive()
    }
}

impl<C> Reloading<C> {
    /// Builds the first config from the provider's material.
    ///
    /// # Errors
    ///
    /// When `build` fails on it.
    pub(crate) fn new(
        provider: Arc<dyn CertificateProvider>,
        build: impl Fn(&KeyMaterial) -> Result<C, Error> + Send + Sync + 'static,
    ) -> Result<Self, Error> {
        let material = provider.material();
        let config = Arc::new(build(&material)?);
        Ok(Reloading {
            provider,
            build: Box::new(build),
            current: Mutex::new((material, config)),
        })
    }

    /// The config for a new handshake.
    pub(crate) fn current(&self) -> Arc<C> {
        let material = self.provider.material();
        let mut current = self.current.lock().unwrap_or_else(|e| e.into_inner());
        if !Arc::ptr_eq(&material, &current.0) {
            match (self.build)(&material) {
                Ok(config) => current.1 = Arc::new(config),
                Err(error) => tracing::warn!(%error, "kept the TLS config in use"),
            }
            // Not again for the same material.
            current.0 = material;
        }
        current.1.clone()
    }
}

#[cfg(test)]
mod tests;

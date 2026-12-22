//! Certificate revocation lists (gRFC A69): the CRL type, the provider
//! trait, fixed CRLs and a directory reread on an interval.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rustls::pki_types::CertificateRevocationListDer;
use rustls::pki_types::pem::PemObject;
use x509_parser::prelude::FromDer;
use x509_parser::revocation_list::CertificateRevocationList;

use super::{Error, tls_error};
use crate::rt;

/// One X.509 certificate revocation list, as gRPC C++'s
/// `CertificateRevocationList`.
///
/// Give CRLs to a TLS config through a [`CrlProvider`]:
/// [`StaticCrlProvider`] for a fixed set, [`DirectoryCrlProvider`] for a
/// directory that is reread.
#[derive(Clone, PartialEq, Eq)]
pub struct Crl {
    der: CertificateRevocationListDer<'static>,
    issuer: Vec<u8>,
}

impl fmt::Debug for Crl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Crl")
            .field("len", &self.der.as_ref().len())
            .finish_non_exhaustive()
    }
}

impl Crl {
    /// A CRL from its DER encoding.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] when `der` isn't one DER-encoded CRL.
    pub fn from_der(der: impl Into<Vec<u8>>) -> Result<Crl, Error> {
        let der = der.into();
        let issuer = match CertificateRevocationList::from_der(&der) {
            Ok((rest, _)) if !rest.is_empty() => {
                return Err(tls_error("invalid CRL: trailing data after it"));
            }
            Ok((_, crl)) => crl.tbs_cert_list.issuer.as_raw().to_vec(),
            Err(e) => return Err(tls_error(format!("invalid CRL: {e}"))),
        };
        Ok(Crl {
            der: CertificateRevocationListDer::from(der),
            issuer,
        })
    }

    /// The CRLs in a PEM file (`-----BEGIN X509 CRL-----` blocks; a file
    /// may hold several).
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] when the PEM holds no CRL, or one that doesn't parse.
    pub fn from_pem(pem: impl AsRef<[u8]>) -> Result<Vec<Crl>, Error> {
        let crls = CertificateRevocationListDer::pem_slice_iter(pem.as_ref())
            .map(|der| {
                let der = der.map_err(|e| tls_error(format!("invalid CRL PEM: {e}")))?;
                Crl::from_der(der.as_ref().to_vec())
            })
            .collect::<Result<Vec<_>, _>>()?;
        if crls.is_empty() {
            return Err(tls_error("no CRL in the PEM"));
        }
        Ok(crls)
    }

    /// The DER encoding of the CRL's issuer name.
    pub fn issuer(&self) -> &[u8] {
        &self.issuer
    }

    /// The DER encoding, for rustls.
    pub(crate) fn der(&self) -> &CertificateRevocationListDer<'static> {
        &self.der
    }

    /// The CRLs in a file's bytes: PEM, or else one DER CRL.
    fn from_file_bytes(bytes: &[u8]) -> Result<Vec<Crl>, Error> {
        if bytes.windows(10).any(|w| w == b"-----BEGIN") {
            Crl::from_pem(bytes)
        } else {
            Crl::from_der(bytes.to_vec()).map(|crl| vec![crl])
        }
    }
}

/// Where a TLS config gets the CRLs it checks peer certificates against
/// (gRFC A69; gRPC C++'s `CrlProvider`).
///
/// Give one to
/// [`ServerTlsConfig::crl_provider`](super::ServerTlsConfig::crl_provider)
/// or
/// [`ClientTlsConfig::crl_provider`](super::ClientTlsConfig::crl_provider).
/// Each new handshake asks it for the current CRLs; when it hands out a
/// different `Arc` than before, the verifier is rebuilt with them. New
/// connections then check against the new CRLs; connections already open
/// aren't checked again.
///
/// One provider serves every slot, so it is `Send + Sync`. `crls` runs on
/// the handshake path: keep it cheap, as [`StaticCrlProvider`] and
/// [`DirectoryCrlProvider`] do.
pub trait CrlProvider: Send + Sync + 'static {
    /// The current CRLs.
    fn crls(&self) -> Arc<[Crl]>;
}

/// A fixed set of CRLs (gRPC C++'s `StaticCrlProvider`).
#[derive(Debug, Clone)]
pub struct StaticCrlProvider {
    crls: Arc<[Crl]>,
}

impl StaticCrlProvider {
    /// A provider of `crls`.
    pub fn new(crls: impl IntoIterator<Item = Crl>) -> Self {
        StaticCrlProvider {
            crls: crls.into_iter().collect(),
        }
    }

    /// A provider of the CRLs in `paths`, each a PEM file (of one CRL or
    /// several) or a DER file, read once now.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] when a file can't be read or isn't a CRL.
    pub fn from_files(paths: impl IntoIterator<Item = impl AsRef<Path>>) -> Result<Self, Error> {
        let mut crls = Vec::new();
        for path in paths {
            let path = path.as_ref();
            let bytes = read_file(path)?;
            crls.extend(
                Crl::from_file_bytes(&bytes)
                    .map_err(|e| tls_error(format!("{}: {e}", path.display())))?,
            );
        }
        Ok(StaticCrlProvider::new(crls))
    }
}

impl CrlProvider for StaticCrlProvider {
    fn crls(&self) -> Arc<[Crl]> {
        self.crls.clone()
    }
}

/// What a [`DirectoryCrlProvider`] calls with each error of a reload.
type OnError = Arc<dyn Fn(&Error) + Send + Sync>;

/// Every CRL file in a directory, reread on an interval (gRPC C++'s
/// `DirectoryReloaderCrlProvider`).
///
/// Each file in the directory (not its subdirectories) is a PEM file of one
/// CRL or several, or one DER CRL. The provider keeps one CRL per issuer;
/// when two files have the same issuer, the one whose name sorts last wins.
///
/// It reads the directory when built, and again at most once per refresh
/// interval, during a handshake: no thread, no timer. When a reread has
/// errors (a file that can't be read or doesn't parse), each is passed to
/// [`on_reload_error`](DirectoryCrlProviderBuilder::on_reload_error), the
/// CRLs that did read replace those of the same issuers, and the others
/// stay as they were, as in gRPC C++. A directory that can't be listed
/// keeps every CRL in use.
///
/// ```no_run
/// # #[cfg(feature = "tls")] {
/// use std::sync::Arc;
/// use std::time::Duration;
/// use grpc_compio::transport::{DirectoryCrlProvider, ServerTlsConfig};
///
/// # fn f() -> Result<(), grpc_compio::transport::Error> {
/// let crls = DirectoryCrlProvider::builder("/etc/tls/crls")
///     .refresh_interval(Duration::from_secs(300))
///     .build()?;
/// let tls = ServerTlsConfig::new().crl_provider(Arc::new(crls));
/// # Ok(()) }
/// # }
/// ```
pub struct DirectoryCrlProvider {
    dir: PathBuf,
    interval: Duration,
    on_error: OnError,
    state: Mutex<DirState>,
}

impl fmt::Debug for DirectoryCrlProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DirectoryCrlProvider")
            .field("dir", &self.dir)
            .field("interval", &self.interval)
            .finish_non_exhaustive()
    }
}

struct DirState {
    /// When the directory was last read; `None` until the first handshake,
    /// which starts the clock.
    checked: Option<Instant>,
    by_issuer: ByIssuer,
    current: Arc<[Crl]>,
}

/// Builds a [`DirectoryCrlProvider`].
pub struct DirectoryCrlProviderBuilder {
    dir: PathBuf,
    interval: Duration,
    on_error: Option<OnError>,
}

impl fmt::Debug for DirectoryCrlProviderBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DirectoryCrlProviderBuilder")
            .field("dir", &self.dir)
            .field("interval", &self.interval)
            .finish_non_exhaustive()
    }
}

impl DirectoryCrlProvider {
    /// The default time between reads of the directory: one minute.
    pub const DEFAULT_REFRESH_INTERVAL: Duration = Duration::from_secs(60);

    /// A builder for the CRLs in `dir`.
    pub fn builder(dir: impl Into<PathBuf>) -> DirectoryCrlProviderBuilder {
        DirectoryCrlProviderBuilder {
            dir: dir.into(),
            interval: Self::DEFAULT_REFRESH_INTERVAL,
            on_error: None,
        }
    }

    /// Reads the directory again now, whatever the interval says. Returns
    /// whether the CRLs changed.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] when the directory can't be listed (every CRL in use
    /// is kept), or with the first file that can't be read or isn't a CRL
    /// (the CRLs read are used, as the type's documentation says).
    pub fn refresh(&self) -> Result<bool, Error> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        self.reload(&mut state)
    }

    fn reload(&self, state: &mut DirState) -> Result<bool, Error> {
        let (read, errors) = read_dir(&self.dir).inspect_err(|error| (self.on_error)(error))?;
        for error in &errors {
            (self.on_error)(error);
        }
        let by_issuer = if errors.is_empty() {
            read
        } else {
            let mut merged = state.by_issuer.clone();
            merged.extend(read);
            merged
        };
        let changed = by_issuer != state.by_issuer;
        if changed {
            state.current = by_issuer.values().cloned().collect();
            state.by_issuer = by_issuer;
        }
        match errors.into_iter().next() {
            Some(error) => Err(error),
            None => Ok(changed),
        }
    }
}

impl DirectoryCrlProviderBuilder {
    /// How often, at most, to read the directory again. Default one minute.
    pub fn refresh_interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Called with each error of a reread (gRPC C++'s
    /// `reload_error_callback`). Default: a warning in the log.
    pub fn on_reload_error(mut self, on_error: impl Fn(&Error) + Send + Sync + 'static) -> Self {
        self.on_error = Some(Arc::new(on_error));
        self
    }

    /// Reads the directory for the first time.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] when the directory can't be listed, or a file in it
    /// can't be read or isn't a CRL: the first read must succeed.
    pub fn build(self) -> Result<DirectoryCrlProvider, Error> {
        let (by_issuer, errors) = read_dir(&self.dir)?;
        if let Some(error) = errors.into_iter().next() {
            return Err(error);
        }
        let on_error = self
            .on_error
            .unwrap_or_else(|| Arc::new(|error: &Error| tracing::warn!(%error, "reloading CRLs")));
        Ok(DirectoryCrlProvider {
            dir: self.dir,
            interval: self.interval,
            on_error,
            state: Mutex::new(DirState {
                checked: None,
                current: by_issuer.values().cloned().collect(),
                by_issuer,
            }),
        })
    }
}

impl CrlProvider for DirectoryCrlProvider {
    fn crls(&self) -> Arc<[Crl]> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = rt::now();
        match state.checked {
            None => state.checked = Some(now),
            Some(checked) if now.saturating_duration_since(checked) >= self.interval => {
                state.checked = Some(now);
                match self.reload(&mut state) {
                    Ok(true) => tracing::info!(dir = %self.dir.display(), "reloaded CRLs"),
                    Ok(false) => {}
                    // Already reported to `on_error`.
                    Err(_) => {}
                }
            }
            Some(_) => {}
        }
        state.current.clone()
    }
}

fn read_file(path: &Path) -> Result<Vec<u8>, Error> {
    // CRL files on the real disk, as an operator updates them.
    rt::on_the_real_disk(|| std::fs::read(path))
        .map_err(|e| tls_error(format!("read {}: {e}", path.display())))
}

/// CRLs by the DER of their issuer's name.
type ByIssuer = BTreeMap<Vec<u8>, Crl>;

/// The CRLs of each file in `dir` by issuer, and the files' errors.
fn read_dir(dir: &Path) -> Result<(ByIssuer, Vec<Error>), Error> {
    let mut paths = rt::on_the_real_disk(|| {
        std::fs::read_dir(dir)?
            .map(|entry| entry.map(|e| e.path()))
            .collect::<std::io::Result<Vec<_>>>()
    })
    .map_err(|e| tls_error(format!("list CRL directory {}: {e}", dir.display())))?;
    paths.sort();
    let mut by_issuer = BTreeMap::new();
    let mut errors = Vec::new();
    for path in paths {
        if rt::on_the_real_disk(|| path.is_dir()) {
            continue;
        }
        let crls = read_file(&path).and_then(|bytes| {
            Crl::from_file_bytes(&bytes).map_err(|e| tls_error(format!("{}: {e}", path.display())))
        });
        match crls {
            Ok(crls) => {
                for crl in crls {
                    by_issuer.insert(crl.issuer.clone(), crl);
                }
            }
            Err(error) => errors.push(error),
        }
    }
    Ok((by_issuer, errors))
}

#[cfg(test)]
pub(super) mod tests;

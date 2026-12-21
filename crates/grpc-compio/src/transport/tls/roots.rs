//! The roots a client trusts when it is given none: gRPC's default roots.
//!
//! As gRPC's other implementations pick them, the first of these that has
//! certificates:
//!
//! 1. the PEM file named by `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH`;
//! 2. the operating system's trust store, unless
//!    `GRPC_NOT_USE_SYSTEM_SSL_ROOTS` is set;
//! 3. the bundled Mozilla roots, with the `tls-webpki-roots` feature.
//!
//! They are chosen once per process, the first time a config needs them.

use std::ffi::OsStr;
use std::path::Path;
use std::sync::OnceLock;

use rustls::RootCertStore;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;

use super::tls_error;
use crate::transport::Error;

/// A PEM file of roots that replaces the others.
pub(super) const ROOTS_FILE_ENV: &str = "GRPC_DEFAULT_SSL_ROOTS_FILE_PATH";
/// When true, the OS trust store is not used.
pub(super) const NO_SYSTEM_ROOTS_ENV: &str = "GRPC_NOT_USE_SYSTEM_SSL_ROOTS";

/// The default roots, chosen on first use.
pub(super) fn default_roots() -> Result<&'static RootCertStore, Error> {
    static ROOTS: OnceLock<Result<RootCertStore, String>> = OnceLock::new();
    ROOTS
        .get_or_init(|| {
            let file = std::env::var_os(ROOTS_FILE_ENV).filter(|p| !p.is_empty());
            let use_system = !env_flag(std::env::var_os(NO_SYSTEM_ROOTS_ENV).as_deref());
            // Host configuration, read from the real disk.
            crate::rt::on_the_real_disk(|| {
                choose(
                    file.as_deref().map(Path::new),
                    use_system
                        .then_some(&system_roots as &dyn Fn() -> Result<RootCertStore, String>),
                    bundled_roots(),
                )
            })
        })
        .as_ref()
        .map_err(tls_error)
}

/// The first of `file`, `system` and `bundled` that has roots. A file that
/// can't be read or has none is skipped with a warning.
fn choose(
    file: Option<&Path>,
    system: Option<&dyn Fn() -> Result<RootCertStore, String>>,
    bundled: Option<RootCertStore>,
) -> Result<RootCertStore, String> {
    let mut tried = Vec::new();
    if let Some(path) = file {
        match roots_from_file(path) {
            Ok(roots) => return Ok(roots),
            Err(error) => {
                tracing::warn!(
                    path = %path.display(),
                    %error,
                    "{ROOTS_FILE_ENV} has no usable roots; trying the next default"
                );
                tried.push(format!("{ROOTS_FILE_ENV}: {error}"));
            }
        }
    }
    match system {
        Some(system) => match system() {
            Ok(roots) => return Ok(roots),
            Err(error) => tried.push(error),
        },
        None => tried.push(format!("the OS trust store is off ({NO_SYSTEM_ROOTS_ENV})")),
    }
    if let Some(roots) = bundled {
        return Ok(roots);
    }
    tried.push("no bundled roots (the tls-webpki-roots feature is off)".to_owned());
    Err(format!(
        "no default trust roots: {}; give a CA certificate",
        tried.join("; ")
    ))
}

/// The certificates of a PEM file.
fn roots_from_file(path: &Path) -> Result<RootCertStore, String> {
    let pem = std::fs::read(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let certs = CertificateDer::pem_slice_iter(&pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("invalid PEM in {}: {e}", path.display()))?;
    store_of(certs).ok_or_else(|| format!("no certificate in {}", path.display()))
}

/// The OS trust store (loaded once, shared with `native_roots`).
fn system_roots() -> Result<RootCertStore, String> {
    let certs = native_roots().map_err(|e| e.to_string())?;
    store_of(certs.iter().cloned()).ok_or_else(|| "the OS trust store has no usable roots".into())
}

/// The certificates rustls can use as roots (others are skipped, as an OS
/// would), or `None` if that leaves none.
fn store_of(certs: impl IntoIterator<Item = CertificateDer<'static>>) -> Option<RootCertStore> {
    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(certs);
    (!roots.is_empty()).then_some(roots)
}

/// Mozilla's roots, bundled by the `tls-webpki-roots` feature.
pub(super) fn bundled_roots() -> Option<RootCertStore> {
    #[cfg(feature = "tls-webpki-roots")]
    {
        Some(RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        })
    }
    #[cfg(not(feature = "tls-webpki-roots"))]
    {
        None
    }
}

/// Whether `value` turns a boolean environment variable on.
fn env_flag(value: Option<&OsStr>) -> bool {
    value
        .and_then(OsStr::to_str)
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}

/// The operating system's CA certificates, loaded on first use and kept
/// for the life of the process.
pub(super) fn native_roots() -> Result<&'static [CertificateDer<'static>], super::Error> {
    static ROOTS: OnceLock<Result<Vec<CertificateDer<'static>>, String>> = OnceLock::new();
    let loaded = ROOTS.get_or_init(|| {
        // The host's configuration, read from the real disk.
        let found = crate::rt::on_the_real_disk(rustls_native_certs::load_native_certs);
        if found.certs.is_empty() {
            let why = found
                .errors
                .first()
                .map_or_else(|| "it is empty".to_owned(), ToString::to_string);
            return Err(format!("cannot load the OS trust store: {why}"));
        }
        Ok(found.certs)
    });
    loaded.as_deref().map_err(super::tls_error)
}

#[cfg(test)]
mod tests;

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
    let certs = super::native_roots().map_err(|e| e.to_string())?;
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

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    fn ca(name: &str) -> String {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, name);
        let key = rcgen::KeyPair::generate().unwrap();
        params.self_signed(&key).unwrap().pem()
    }

    fn store(pem: &str) -> RootCertStore {
        store_of(CertificateDer::pem_slice_iter(pem.as_bytes()).map(Result::unwrap)).unwrap()
    }

    fn file(name: &str, contents: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "grpc-compio-default-roots-{}-{name}",
            std::process::id()
        ));
        std::fs::write(&path, contents).unwrap();
        path
    }

    #[test]
    fn the_roots_file_comes_first() {
        let path = file("first", &ca("from the file"));
        let system = || Ok(store(&ca("system")));
        let roots = choose(Some(&path), Some(&system), None).unwrap();
        assert_eq!(
            roots.roots,
            store(&std::fs::read_to_string(&path).unwrap()).roots
        );
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn an_unusable_file_falls_back_to_the_os() {
        let system_pem = ca("system");
        let system = || Ok(store(&system_pem));
        let empty = file("empty", "no certificates here");
        let missing = Path::new("/nonexistent/grpc-compio/roots.pem");
        for path in [empty.as_path(), missing] {
            let roots = choose(Some(path), Some(&system), None).unwrap();
            assert_eq!(roots.roots, store(&system_pem).roots);
        }
        let _ = std::fs::remove_file(empty);
    }

    /// A roots file skipped for the OS store is reported with a warning
    /// naming the file and why.
    #[test]
    fn a_skipped_file_is_warned_about() {
        let system_pem = ca("system");
        let system = || Ok(store(&system_pem));
        let bad = file(
            "bad-pem",
            "-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n",
        );
        let (roots, events) = crate::transport::transport_tests::capture(|| {
            choose(Some(&bad), Some(&system), None).unwrap()
        });
        assert_eq!(roots.roots, store(&system_pem).roots);
        assert!(
            crate::transport::transport_tests::logged(
                &events,
                &["has no usable roots", "invalid PEM in", "bad-pem"]
            ),
            "{events:?}"
        );
        let _ = std::fs::remove_file(bad);
    }

    /// The OS trust store: its usable roots, or why there are none.
    #[test]
    fn the_os_store_has_roots_or_says_why_not() {
        match system_roots() {
            Ok(roots) => assert!(!roots.is_empty()),
            Err(error) => assert!(error.contains("trust store"), "{error}"),
        }
    }

    #[test]
    fn the_bundled_roots_come_last() {
        let bundled = store(&ca("bundled"));
        let no_system = || Err("cannot load the OS trust store: it is empty".to_owned());
        let roots = choose(None, Some(&no_system), Some(bundled.clone())).unwrap();
        assert_eq!(roots.roots, bundled.roots);
        // With the OS store off too.
        let roots = choose(None, None, Some(bundled.clone())).unwrap();
        assert_eq!(roots.roots, bundled.roots);
    }

    #[test]
    fn nothing_left_says_what_was_tried() {
        let no_system = || Err("cannot load the OS trust store: it is empty".to_owned());
        let err = choose(None, Some(&no_system), None).unwrap_err();
        assert!(
            err.contains("trust store") && err.contains("tls-webpki-roots"),
            "{err}"
        );
        let err = choose(None, None, None).unwrap_err();
        assert!(err.contains(NO_SYSTEM_ROOTS_ENV), "{err}");
    }

    #[test]
    fn flags() {
        assert!(env_flag(Some(OsStr::new("1"))));
        assert!(env_flag(Some(OsStr::new("True"))));
        assert!(env_flag(Some(OsStr::new("yes"))));
        assert!(!env_flag(Some(OsStr::new("0"))));
        assert!(!env_flag(Some(OsStr::new(""))));
        assert!(!env_flag(None));
    }

    #[cfg(feature = "tls-webpki-roots")]
    #[test]
    fn the_bundled_roots_are_mozillas() {
        assert!(bundled_roots().unwrap().len() > 100);
    }
}

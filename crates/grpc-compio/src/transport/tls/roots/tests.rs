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

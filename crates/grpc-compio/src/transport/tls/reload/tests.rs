//! Reloading, the store and the file watcher, without the network.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

use rcgen::{CertificateParams, KeyPair};

/// A self-signed certificate for `name` and its key, in PEM.
fn pem(name: &str) -> (String, String) {
    let key = KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let cert = CertificateParams::new(vec![name.to_owned()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    (cert.pem(), key.serialize_pem())
}

fn identity(pair: &(String, String)) -> KeyMaterial {
    KeyMaterial::new().with_identity(Identity::from_pem(&pair.0, &pair.1))
}

#[test]
fn material_checks_that_the_key_is_the_certificates() {
    let a = pem("a");
    let b = pem("b");
    identity(&a).check().unwrap();
    KeyMaterial::new()
        .with_roots(Certificate::from_pem(&a.0))
        .check()
        .unwrap();
    KeyMaterial::new().check().unwrap();
    let mixed = KeyMaterial::new().with_identity(Identity::from_pem(&a.0, &b.1));
    assert!(mixed.check().is_err());
    let garbage = KeyMaterial::new().with_identity(Identity::from_pem("x", &a.1));
    assert!(garbage.check().is_err());
    let no_roots = KeyMaterial::new().with_roots(Certificate::from_pem("nothing"));
    assert!(no_roots.check().is_err());
}

#[test]
fn the_store_hands_out_what_it_was_given_and_refuses_bad_material() {
    let a = pem("a");
    let b = pem("b");
    let store = CertificateStore::new(identity(&a)).unwrap();
    let first = store.material();
    assert!(
        Arc::ptr_eq(&first, &store.material()),
        "unchanged: same Arc"
    );
    let bad = KeyMaterial::new().with_identity(Identity::from_pem(&b.0, &a.1));
    assert!(store.update(bad).is_err());
    assert!(
        Arc::ptr_eq(&first, &store.material()),
        "kept after a refusal"
    );
    store.update(identity(&b)).unwrap();
    let second = store.material();
    assert!(!Arc::ptr_eq(&first, &second));
    assert_eq!(second.identity().unwrap().cert.get_ref(), b.0.as_bytes());
    assert!(
        CertificateStore::new(KeyMaterial::new().with_identity(Identity::from_pem(&a.0, &b.1)))
            .is_err()
    );
}

/// Hands out whatever was set last.
struct Fake(Mutex<Arc<KeyMaterial>>);

impl CertificateProvider for Fake {
    fn material(&self) -> Arc<KeyMaterial> {
        self.0.lock().unwrap().clone()
    }
}

#[test]
fn a_config_is_rebuilt_only_when_the_material_changes() {
    let fake = Arc::new(Fake(Mutex::new(Arc::new(KeyMaterial::new()))));
    let builds = Arc::new(AtomicUsize::new(0));
    let counted = builds.clone();
    // The config is the build's number; material with roots fails to build.
    let certs: Arc<dyn CertificateProvider> = fake.clone();
    let reloading = Reloading::new(
        Some(certs),
        None,
        move |material: &KeyMaterial, _: &[Crl]| {
            if material.roots().is_some() {
                return Err(tls_error("no"));
            }
            Ok(counted.fetch_add(1, Ordering::SeqCst))
        },
    )
    .unwrap();
    assert_eq!(*reloading.current(), 0);
    assert_eq!(*reloading.current(), 0);
    assert_eq!(builds.load(Ordering::SeqCst), 1);
    *fake.0.lock().unwrap() = Arc::new(KeyMaterial::new());
    assert_eq!(*reloading.current(), 1);
    assert_eq!(*reloading.current(), 1);
    // Material that doesn't build: the last config stays, and the build
    // isn't tried again until the material changes.
    *fake.0.lock().unwrap() = Arc::new(KeyMaterial::new().with_roots(Certificate::from_pem("x")));
    assert_eq!(*reloading.current(), 1);
    assert_eq!(*reloading.current(), 1);
    assert_eq!(builds.load(Ordering::SeqCst), 2);
    *fake.0.lock().unwrap() = Arc::new(KeyMaterial::new());
    assert_eq!(*reloading.current(), 2);
}

#[test]
fn the_first_build_must_succeed() {
    let fake = Arc::new(Fake(Mutex::new(Arc::new(KeyMaterial::new()))));
    let failed = Reloading::<()>::new(Some(fake), None, |_: &KeyMaterial, _: &[Crl]| {
        Err(tls_error("no"))
    });
    assert!(failed.is_err());
}

/// A directory of its own under the temporary directory.
fn dir(test: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("grpc-compio-reload-{}-{test}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn the_watcher_needs_files_that_read_and_check_out() {
    let dir = dir("needs");
    assert!(PemFileWatcher::builder().build().is_err());
    let missing = PemFileWatcher::builder()
        .roots(dir.join("missing.pem"))
        .build()
        .unwrap_err();
    assert!(missing.to_string().contains("missing.pem"), "{missing}");
    let a = pem("a");
    let b = pem("b");
    std::fs::write(dir.join("cert.pem"), &a.0).unwrap();
    std::fs::write(dir.join("key.pem"), &b.1).unwrap();
    let mismatched = PemFileWatcher::builder()
        .identity(dir.join("cert.pem"), dir.join("key.pem"))
        .build();
    assert!(mismatched.is_err());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn the_watcher_picks_up_a_whole_rotation_only() {
    let dir = dir("rotation");
    let (cert, key, ca) = (
        dir.join("cert.pem"),
        dir.join("key.pem"),
        dir.join("ca.pem"),
    );
    let a = pem("a");
    let b = pem("b");
    std::fs::write(&cert, &a.0).unwrap();
    std::fs::write(&key, &a.1).unwrap();
    std::fs::write(&ca, &a.0).unwrap();
    let watcher = PemFileWatcher::builder()
        .identity(&cert, &key)
        .roots(&ca)
        .build()
        .unwrap();
    let first = watcher.state.lock().unwrap().current.clone();
    assert!(!watcher.refresh().unwrap(), "nothing changed");
    // Half a rotation: the new certificate with the old key.
    std::fs::write(&cert, &b.0).unwrap();
    assert!(watcher.refresh().is_err());
    assert!(Arc::ptr_eq(&first, &watcher.state.lock().unwrap().current));
    // The rest of it.
    std::fs::write(&key, &b.1).unwrap();
    assert!(watcher.refresh().unwrap());
    let second = watcher.state.lock().unwrap().current.clone();
    assert_eq!(second.identity().unwrap().cert.get_ref(), b.0.as_bytes());
    assert_eq!(second.roots().unwrap().get_ref(), a.0.as_bytes());
    // A file that goes away keeps the material in use.
    std::fs::remove_file(&ca).unwrap();
    assert!(watcher.refresh().is_err());
    assert!(Arc::ptr_eq(&second, &watcher.state.lock().unwrap().current));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// CRLs a test replaces.
struct FakeCrls(Mutex<Arc<[Crl]>>);

impl CrlProvider for FakeCrls {
    fn crls(&self) -> Arc<[Crl]> {
        self.0.lock().unwrap().clone()
    }
}

#[test]
fn a_config_is_rebuilt_when_the_crls_change() {
    let fake = Arc::new(FakeCrls(Mutex::new(Arc::from([]))));
    let crls: Arc<dyn CrlProvider> = fake.clone();
    // The config is the number of CRLs it was built with.
    let reloading = Reloading::new(None, Some(crls), |_: &KeyMaterial, crls: &[Crl]| {
        Ok(crls.len())
    })
    .unwrap();
    assert_eq!(*reloading.current(), 0);
    let crl = super::super::crl::tests::crl_pem();
    *fake.0.lock().unwrap() = Crl::from_pem(&crl).unwrap().into();
    assert_eq!(*reloading.current(), 1);
    // The same Arc again: no rebuild, the same config.
    let first = reloading.current();
    assert!(Arc::ptr_eq(&first, &reloading.current()));
}
/// What `Debug` shows: a watcher its files and interval, the others only
/// their type.
#[test]
fn debug_shows_the_watched_files_and_no_material() {
    let dir = dir("debug");
    let a = pem("a");
    std::fs::write(dir.join("ca.pem"), &a.0).unwrap();
    let watcher = PemFileWatcher::builder()
        .roots(dir.join("ca.pem"))
        .refresh_interval(Duration::from_secs(5))
        .build()
        .unwrap();
    let shown = format!("{watcher:?}");
    assert!(
        shown.starts_with("PemFileWatcher { files: Files {")
            && shown.contains("ca.pem")
            && shown.contains("interval: 5s"),
        "{shown}"
    );
    let store = CertificateStore::new(identity(&a)).unwrap();
    assert_eq!(format!("{store:?}"), "CertificateStore { .. }");
    let certs: Arc<dyn CertificateProvider> = Arc::new(store);
    let reloading = Reloading::new(Some(certs), None, |_: &KeyMaterial, _: &[Crl]| Ok(())).unwrap();
    assert_eq!(format!("{reloading:?}"), "Reloading { .. }");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A store whose lock a panicking thread poisoned still hands out its
/// material.
#[test]
fn a_poisoned_store_still_hands_out_its_material() {
    let a = pem("a");
    let store = Arc::new(CertificateStore::new(identity(&a)).unwrap());
    let poisoner = store.clone();
    let panicked = std::thread::spawn(move || {
        let _held = poisoner.current.write().unwrap();
        panic!("poisoning the store's lock");
    })
    .join();
    assert!(panicked.is_err());
    assert!(store.current.is_poisoned());
    let material = store.material();
    assert_eq!(material.identity().unwrap().cert.get_ref(), a.0.as_bytes());
}

/// Once the interval is up, a handshake looks at the files: unchanged
/// files keep the material quietly, and files that no longer check out
/// keep it with a warning.
#[test]
fn a_handshake_after_the_interval_rereads_the_files() {
    let dir = dir("interval");
    let (cert, key) = (dir.join("cert.pem"), dir.join("key.pem"));
    let a = pem("a");
    let b = pem("b");
    std::fs::write(&cert, &a.0).unwrap();
    std::fs::write(&key, &a.1).unwrap();
    let watcher = PemFileWatcher::builder()
        .identity(&cert, &key)
        .refresh_interval(Duration::ZERO)
        .build()
        .unwrap();
    // The first handshake starts the clock.
    let first = watcher.material();
    let (same, events) = crate::transport::transport_tests::capture(|| watcher.material());
    assert!(Arc::ptr_eq(&first, &same));
    assert!(events.is_empty(), "{events:?}");
    // Half a rotation: the new certificate with the old key.
    std::fs::write(&cert, &b.0).unwrap();
    let (kept, events) = crate::transport::transport_tests::capture(|| watcher.material());
    assert!(Arc::ptr_eq(&first, &kept));
    assert!(
        crate::transport::transport_tests::logged(&events, &["kept the TLS certificates in use"]),
        "{events:?}"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

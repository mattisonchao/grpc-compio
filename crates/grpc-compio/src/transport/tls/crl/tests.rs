//! CRL parsing and the providers, without the network.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

use rcgen::{
    BasicConstraints, CertificateParams, CertificateRevocationListParams, CertifiedIssuer, DnType,
    IsCa, KeyIdMethod, KeyPair, RevokedCertParams, SerialNumber, date_time_ymd,
};

fn ca(name: &str) -> CertifiedIssuer<'static, KeyPair> {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.distinguished_name.push(DnType::CommonName, name);
    let key = KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    CertifiedIssuer::self_signed(params, key).unwrap()
}

/// A PEM CRL from `ca` revoking `serials`.
fn crl_of(ca: &CertifiedIssuer<'static, KeyPair>, number: u64, serials: &[u64]) -> String {
    CertificateRevocationListParams {
        this_update: date_time_ymd(2025, 1, 1),
        next_update: date_time_ymd(2099, 1, 1),
        crl_number: SerialNumber::from(number),
        issuing_distribution_point: None,
        revoked_certs: serials
            .iter()
            .map(|&serial| RevokedCertParams {
                serial_number: SerialNumber::from(serial),
                revocation_time: date_time_ymd(2025, 1, 1),
                reason_code: None,
                invalidity_date: None,
            })
            .collect(),
        key_identifier_method: KeyIdMethod::Sha256,
    }
    .signed_by(ca)
    .unwrap()
    .pem()
    .unwrap()
}

/// A PEM CRL of a fresh CA, for other modules' tests.
pub(crate) fn crl_pem() -> String {
    crl_of(&ca("crl test CA"), 1, &[7])
}

/// A directory of its own under the system temp directory, removed on
/// drop.
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> TempDir {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "grpc-compio-crl-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn crls_parse_from_pem_and_der() {
    let ca = ca("parse CA");
    let pem = format!("{}{}", crl_of(&ca, 1, &[1]), crl_of(&ca, 2, &[2]));
    let crls = Crl::from_pem(&pem).unwrap();
    assert_eq!(crls.len(), 2);
    assert!(!crls[0].issuer().is_empty());
    assert_eq!(crls[0].issuer(), crls[1].issuer());
    let der = crls[0].der().as_ref().to_vec();
    assert_eq!(Crl::from_der(der.clone()).unwrap(), crls[0]);
    assert!(format!("{:?}", crls[0]).starts_with("Crl"));
    // Files: PEM or DER.
    assert_eq!(Crl::from_file_bytes(pem.as_bytes()).unwrap().len(), 2);
    assert_eq!(Crl::from_file_bytes(&der).unwrap(), vec![crls[0].clone()]);
}

#[test]
fn bad_crls_are_refused() {
    let err = Crl::from_der(b"not a crl".to_vec()).unwrap_err();
    assert!(err.to_string().contains("invalid CRL"), "{err}");
    let mut der = Crl::from_pem(crl_pem()).unwrap()[0].der().as_ref().to_vec();
    der.push(0);
    let err = Crl::from_der(der).unwrap_err();
    assert!(err.to_string().contains("trailing data"), "{err}");
    let err = Crl::from_pem("no PEM here").unwrap_err();
    assert!(err.to_string().contains("no CRL"), "{err}");
    let err =
        Crl::from_pem("-----BEGIN X509 CRL-----\nAAAA\n-----END X509 CRL-----\n").unwrap_err();
    assert!(err.to_string().contains("invalid CRL"), "{err}");
}

#[test]
fn a_static_provider_hands_out_the_same_crls() {
    let dir = TempDir::new();
    let path = dir.0.join("a.pem");
    std::fs::write(&path, crl_pem()).unwrap();
    let provider = StaticCrlProvider::from_files([&path]).unwrap();
    let first = provider.crls();
    assert_eq!(first.len(), 1);
    assert!(Arc::ptr_eq(&first, &provider.crls()));
    assert_eq!(StaticCrlProvider::new([]).crls().len(), 0);

    let err = StaticCrlProvider::from_files([dir.0.join("missing")]).unwrap_err();
    assert!(err.to_string().contains("missing"), "{err}");
    std::fs::write(dir.0.join("bad"), "junk").unwrap();
    let err = StaticCrlProvider::from_files([dir.0.join("bad")]).unwrap_err();
    assert!(err.to_string().contains("bad"), "{err}");
}

#[test]
fn a_directory_provider_reads_every_file_and_keeps_one_crl_per_issuer() {
    let dir = TempDir::new();
    let (one, two) = (ca("dir CA 1"), ca("dir CA 2"));
    std::fs::write(dir.0.join("a.pem"), crl_of(&one, 1, &[1])).unwrap();
    // The same issuer again in a later file: it wins.
    std::fs::write(dir.0.join("b.pem"), crl_of(&one, 2, &[1, 2])).unwrap();
    let der = Crl::from_pem(crl_of(&two, 1, &[3])).unwrap()[0]
        .der()
        .as_ref()
        .to_vec();
    std::fs::write(dir.0.join("c.der"), der).unwrap();
    std::fs::create_dir(dir.0.join("subdir")).unwrap();
    let provider = DirectoryCrlProvider::builder(&dir.0).build().unwrap();
    assert!(format!("{provider:?}").contains("DirectoryCrlProvider"));
    let crls = provider.crls();
    assert_eq!(crls.len(), 2);
    let latest = Crl::from_pem(crl_of(&one, 2, &[1, 2])).unwrap();
    // CRLs are signed afresh each time: compare the issuers' entries by
    // issuer only.
    assert!(crls.iter().any(|crl| crl.issuer() == latest[0].issuer()));
    assert!(!provider.refresh().unwrap());
}

#[test]
fn the_first_read_of_a_directory_must_succeed() {
    let dir = TempDir::new();
    let err = DirectoryCrlProvider::builder(dir.0.join("missing"))
        .build()
        .unwrap_err();
    assert!(err.to_string().contains("list CRL directory"), "{err}");
    std::fs::write(dir.0.join("junk.pem"), "not a CRL").unwrap();
    let err = DirectoryCrlProvider::builder(&dir.0).build().unwrap_err();
    assert!(err.to_string().contains("junk.pem"), "{err}");
}

#[test]
fn a_reload_with_errors_keeps_the_crls_it_could_not_read() {
    let dir = TempDir::new();
    let (one, two) = (ca("reload CA 1"), ca("reload CA 2"));
    std::fs::write(dir.0.join("one.pem"), crl_of(&one, 1, &[1])).unwrap();
    std::fs::write(dir.0.join("two.pem"), crl_of(&two, 1, &[2])).unwrap();
    let errors = Arc::new(AtomicUsize::new(0));
    let counted = errors.clone();
    let provider = DirectoryCrlProvider::builder(&dir.0)
        .refresh_interval(Duration::ZERO)
        .on_reload_error(move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
        })
        .build()
        .unwrap();
    let before = provider.crls();
    assert_eq!(before.len(), 2);

    // two.pem half written, one.pem replaced: the new CRL of one is used,
    // two's stays.
    std::fs::write(dir.0.join("one.pem"), crl_of(&one, 2, &[1, 5])).unwrap();
    std::fs::write(dir.0.join("two.pem"), "-----BEGIN X509 CRL-----\nAA").unwrap();
    let err = provider.refresh().unwrap_err();
    assert!(err.to_string().contains("two.pem"), "{err}");
    assert_eq!(errors.load(Ordering::SeqCst), 1);
    let merged = provider.crls();
    assert_eq!(merged.len(), 2);
    assert!(!Arc::ptr_eq(&before, &merged));
    // Exactly one of the CRLs is the one from before: two's.
    assert_eq!(merged.iter().filter(|c| before.contains(c)).count(), 1);

    // Through `crls`, with the zero interval: errors go to the callback
    // only.
    let _ = provider.crls();
    assert!(errors.load(Ordering::SeqCst) >= 2);

    // Fixed: a full read replaces the set; two.pem gone, its CRL goes too.
    std::fs::remove_file(dir.0.join("two.pem")).unwrap();
    assert!(provider.refresh().unwrap());
    assert_eq!(provider.crls().len(), 1);

    // A directory that can't be listed keeps everything.
    let path = dir.0.clone();
    drop(dir);
    assert!(provider.refresh().is_err());
    assert_eq!(provider.crls().len(), 1);
    assert!(!path.exists());
}

#[test]
fn a_directory_is_reread_once_per_interval() {
    let dir = TempDir::new();
    let one = ca("interval CA");
    std::fs::write(dir.0.join("one.pem"), crl_of(&one, 1, &[1])).unwrap();
    let provider = DirectoryCrlProvider::builder(&dir.0)
        .refresh_interval(Duration::from_secs(3600))
        .build()
        .unwrap();
    let first = provider.crls();
    std::fs::write(dir.0.join("one.pem"), crl_of(&one, 2, &[1, 2])).unwrap();
    // Within the interval: not reread.
    assert!(Arc::ptr_eq(&first, &provider.crls()));
    let builder = DirectoryCrlProvider::builder(&dir.0);
    assert!(format!("{builder:?}").contains("DirectoryCrlProviderBuilder"));
    // The default interval and the default error report (a log line).
    let default = builder.build().unwrap();
    assert_eq!(
        default.interval,
        DirectoryCrlProvider::DEFAULT_REFRESH_INTERVAL
    );
    (default.on_error)(&tls_error("logged"));
}

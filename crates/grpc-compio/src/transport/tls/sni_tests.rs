use super::*;

fn enable_sni(config: ClientTlsConfig) -> bool {
    config
        .build("localhost")
        .unwrap()
        .source
        .current()
        .enable_sni
}

#[test]
fn sni_is_sent_unless_turned_off() {
    let rcgen::CertifiedKey { cert, .. } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let built = || ClientTlsConfig::new().ca_certificate(Certificate::from_pem(cert.pem()));
    assert!(enable_sni(built()));
    assert!(!enable_sni(built().send_sni(false)));
    assert!(enable_sni(built().send_sni(false).send_sni(true)));
    // A rustls config of one's own keeps its setting unless told.
    let rustls = built().build("localhost").unwrap().source.current();
    assert!(enable_sni(ClientTlsConfig::from_rustls(rustls.clone())));
    assert!(!enable_sni(
        ClientTlsConfig::from_rustls(rustls).send_sni(false)
    ));
}

/// A reload (new provider material) builds the config again: SNI stays
/// off.
#[test]
fn sni_stays_off_after_a_reload() {
    let ca = |name: &str| {
        let rcgen::CertifiedKey { cert, .. } =
            rcgen::generate_simple_self_signed(vec![name.into()]).unwrap();
        Certificate::from_pem(cert.pem())
    };
    let store = Arc::new(CertificateStore::new(KeyMaterial::new().with_roots(ca("a"))).unwrap());
    let tls = ClientTlsConfig::new()
        .certificate_provider(store.clone())
        .send_sni(false)
        .build("localhost")
        .unwrap();
    let before = tls.source.current();
    assert!(!before.enable_sni);
    store
        .update(KeyMaterial::new().with_roots(ca("b")))
        .unwrap();
    let after = tls.source.current();
    assert!(!Arc::ptr_eq(&before, &after), "rebuilt");
    assert!(!after.enable_sni);
}

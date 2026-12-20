//! Test certificates for TLS and HTTP/3, made on the fly with rcgen.

use std::path::Path;

/// Writes a CA (`ca.pem`) and a certificate it signed for `localhost`
/// (`cert.pem`, `key.pem`) into `dir`.
pub fn write_certs(dir: &Path) -> std::io::Result<()> {
    use rcgen::BasicConstraints;
    use rcgen::CertificateParams;
    use rcgen::CertifiedIssuer;
    use rcgen::DnType;
    use rcgen::IsCa;
    use rcgen::KeyPair;

    let mut ca = CertificateParams::new(Vec::<String>::new()).expect("no names");
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.distinguished_name
        .push(DnType::CommonName, "grpc-compio e2e CA");
    let ca = CertifiedIssuer::self_signed(ca, KeyPair::generate().expect("a key"))
        .expect("the CA signs itself");
    let leaf = CertificateParams::new(vec!["localhost".to_owned()]).expect("a DNS name");
    let key = KeyPair::generate().expect("a key");
    let cert = leaf.signed_by(&key, &ca).expect("the CA signs it");
    std::fs::write(dir.join("ca.pem"), ca.pem())?;
    std::fs::write(dir.join("cert.pem"), cert.pem())?;
    std::fs::write(dir.join("key.pem"), key.serialize_pem())
}

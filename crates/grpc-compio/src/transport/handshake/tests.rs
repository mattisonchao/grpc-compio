use super::*;

#[test]
fn debug_output_names_the_parts_without_the_stream() {
    let io = BoxedIo::new(tokio::io::empty());
    assert_eq!(format!("{io:?}"), "BoxedIo { .. }");
    let secured = Handshaken::new(tokio::io::empty()).with_extension(7u8);
    assert_eq!(format!("{secured:?}"), "Handshaken { extensions: 1, .. }");
}

#[cfg(feature = "server")]
#[test]
fn a_source_makes_a_handshaker_each_time_and_reports_its_auth() {
    struct Plain;
    impl super::super::ServerHandshaker for Plain {
        const AUTH_INFO: AuthInfo = AuthInfo::INSECURE;
        async fn handshake(
            &self,
            io: BoxedIo,
            _: &crate::server::IncomingConnection,
        ) -> io::Result<Handshaken> {
            Ok(Handshaken::new(io))
        }
    }
    let made = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let counted = Arc::clone(&made);
    let source = ServerHandshakerSource::server(move || {
        counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Plain
    });
    let copy = source.clone();
    let _ = (source.get(), copy.get());
    assert_eq!(made.load(std::sync::atomic::Ordering::Relaxed), 2);
    assert_eq!(copy.auth_info(), AuthInfo::INSECURE);
    assert!(format!("{copy:?}").starts_with("Handshaker { auth: AuthInfo"));
}

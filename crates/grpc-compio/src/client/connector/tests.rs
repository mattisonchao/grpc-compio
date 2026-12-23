use super::*;

#[test]
fn targets_default_the_port_by_scheme() {
    let plain = ConnectTarget::new(Uri::from_static("http://[::1]"), Vec::new(), false);
    assert_eq!((plain.host(), plain.port()), ("::1", 80));
    let secure = ConnectTarget::new(Uri::from_static("https://example.com"), Vec::new(), true);
    assert_eq!((secure.host(), secure.port()), ("example.com", 443));
    let explicit = ConnectTarget::new(Uri::from_static("http://h:7"), Vec::new(), true);
    assert_eq!(explicit.port(), 7);
}

#[test]
fn a_local_connector_is_gone_with_its_endpoints() {
    let source = ConnectorSource::local(TcpConnector::new());
    let copy = source.clone();
    assert!(source.get().is_ok());
    drop(source);
    assert!(copy.get().is_ok(), "a copy keeps it");
    let ConnectorSource::Local(key) = &copy else {
        panic!("a local connector is held locally");
    };
    let id = key.id;
    drop(copy);
    assert!(LOCAL.with(|local| !local.borrow().contains_key(&id)));
}

#[test]
fn a_local_connector_fails_on_another_thread() {
    let source = ConnectorSource::local(TcpConnector::new());
    let elsewhere = source.clone();
    let error = std::thread::spawn(move || elsewhere.get().err().map(|e| e.to_string()))
        .join()
        .expect("the thread ends");
    assert!(
        error
            .expect("no connector there")
            .contains("another thread")
    );
    assert!(source.get().is_ok());
}

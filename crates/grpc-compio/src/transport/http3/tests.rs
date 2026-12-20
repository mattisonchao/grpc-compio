use super::*;

use std::any::Any;

use compio::quic::congestion::{Bbr, Cubic, NewReno};
use compio::quic::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use compio::quic::{ClientConfig, Endpoint, ServerConfig};

use crate::rt;
use crate::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};

/// The transport config `tuning` makes, as text (the congestion controller
/// isn't part of it).
fn applied(tuning: QuicTuning) -> String {
    let mut transport = TransportConfig::default();
    tuning.apply(&mut transport);
    format!("{transport:?}")
}

fn with_idle(idle: Option<IdleTimeout>) -> String {
    let mut transport = TransportConfig::default();
    transport.max_idle_timeout(idle);
    format!("{transport:?}")
}

#[test]
fn the_idle_timeout_reaches_the_transport_config() {
    let tuning = |idle_timeout| QuicTuning {
        idle_timeout,
        ..Default::default()
    };
    let thirty = IdleTimeout::try_from(DEFAULT_IDLE_TIMEOUT).unwrap();
    assert_eq!(applied(QuicTuning::default()), with_idle(Some(thirty)));
    let short = Duration::from_millis(250);
    assert_eq!(
        applied(tuning(Some(short))),
        with_idle(Some(IdleTimeout::try_from(short).unwrap()))
    );
    assert_eq!(applied(tuning(None)), with_idle(None), "never closes");
    assert_eq!(
        applied(tuning(Some(Duration::MAX))),
        with_idle(None),
        "past what QUIC carries: never closes"
    );
    assert_eq!(
        applied(tuning(Some(2 * crate::util::LONGEST_TIMER))),
        with_idle(None),
        "longer than a timer takes: never closes"
    );
}

/// The congestion controllers of both ends of a loopback QUIC connection
/// whose ends both use `control`.
async fn controllers(control: CongestionControl) -> [Box<dyn Any>; 2] {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let server_tls = ServerTlsConfig::new()
        .identity(Identity::from_pem(cert.pem(), signing_key.serialize_pem()))
        .build()
        .unwrap();
    let client_tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(cert.pem()))
        .build("localhost")
        .unwrap();
    let mut transport = TransportConfig::default();
    QuicTuning {
        congestion: control,
        ..Default::default()
    }
    .apply(&mut transport);
    let transport = Arc::new(transport);

    let crypto = QuicServerConfig::try_from(server_tls.rustls_config(ALPN)).unwrap();
    let mut server_config = ServerConfig::with_crypto(Arc::new(crypto));
    server_config.transport_config(transport.clone());
    let server = Endpoint::server("127.0.0.1:0", server_config)
        .await
        .unwrap();
    let addr = server.local_addr().unwrap();
    let accepting = rt::spawn(async move {
        let incoming = server.wait_incoming().await.unwrap();
        let connection = incoming.await.unwrap();
        (server, connection)
    });

    let crypto = QuicClientConfig::try_from(client_tls.rustls_config(ALPN)).unwrap();
    let mut client_config = ClientConfig::new(Arc::new(crypto));
    client_config.transport_config(transport);
    let client = Endpoint::client("127.0.0.1:0").await.unwrap();
    let connection = client
        .connect(addr, "localhost", Some(client_config))
        .unwrap()
        .await
        .unwrap();
    let (_server, accepted) = accepting.await.unwrap();
    [
        connection.congestion_state().into_any(),
        accepted.congestion_state().into_any(),
    ]
}

#[test]
fn the_congestion_controller_reaches_the_connection() {
    rt::test(|| async {
        for state in controllers(CongestionControl::default()).await {
            assert!(state.downcast::<Cubic>().is_ok(), "CUBIC by default");
        }
        for state in controllers(CongestionControl::NewReno).await {
            assert!(state.downcast::<NewReno>().is_ok());
        }
        for state in controllers(CongestionControl::Bbr).await {
            assert!(state.downcast::<Bbr>().is_ok());
        }
    });
}

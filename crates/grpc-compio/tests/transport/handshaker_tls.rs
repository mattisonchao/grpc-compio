//! A handshaker and TLS on one endpoint: a connection is secured once, so
//! TLS that comes with a resolved endpoint can't be added to an endpoint
//! with a handshaker, and such an endpoint is never dialed.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use grpc_compio::client::__internal::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::client::lb::Policy;
use grpc_compio::client::{Channel, ConnectTarget, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::credentials::AuthInfo;
use grpc_compio::transport::{BoxedIo, ClientHandshaker, Error, Handshaken, TransportSecurity};
use grpc_compio::{Code, Request, Status, rt};

/// A handshaker that counts its handshakes and refuses each.
struct Counting(Arc<AtomicU32>);

impl ClientHandshaker for Counting {
    const AUTH_INFO: AuthInfo = AuthInfo::ALTS;

    async fn handshake(&self, _: BoxedIo, _: &ConnectTarget) -> io::Result<Handshaken> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Err(io::Error::other("refused"))
    }
}

/// An endpoint secured by a handshaker that counts into `handshakes`.
fn with_handshaker(uri: String, handshakes: &Arc<AtomicU32>) -> Endpoint {
    let handshakes = handshakes.clone();
    Endpoint::from_shared(uri)
        .unwrap()
        .handshaker_with(move || Counting(handshakes.clone()))
        .unwrap()
}

fn security() -> TransportSecurity {
    let pki = crate::certs::Pki::new();
    TransportSecurity::new(pki.client()).unwrap()
}

/// Hands out one update, then nothing more.
struct OneUpdate(Option<ResolverUpdate>);

impl NameResolver for OneUpdate {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        match self.0.take() {
            Some(update) => Ok(update),
            None => std::future::pending().await,
        }
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct Empty {}

/// Prebuilt transport security on an endpoint with a handshaker is a
/// config error, as a TLS config is.
#[test]
fn transport_security_is_refused_on_an_endpoint_with_a_handshaker() {
    let handshakes = Arc::new(AtomicU32::new(0));
    let endpoint = with_handshaker("http://example.com".into(), &handshakes);
    match endpoint.transport_security(&security()) {
        Err(Error::Config(message)) => assert!(
            message.contains("TLS or with a handshaker, not both"),
            "{message}"
        ),
        other => panic!("expected a config error: {:?}", other.map(|_| ())),
    }
}

/// A resolved endpoint whose transport security can't be applied to the
/// template (it has a handshaker) is never dialed: calls fail as
/// unavailable, and neither TLS nor the handshaker runs.
#[test]
fn an_endpoint_whose_security_cannot_be_applied_is_never_dialed() {
    let security = security();
    rt::test(|| {
        let security = security.clone();
        async move {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let handshakes = Arc::new(AtomicU32::new(0));
            let template = with_handshaker(format!("http://{addr}"), &handshakes);
            let endpoint = ResolvedEndpoint::new([addr]).with_attribute(security);
            let channel = Channel::balance_with(
                template,
                OneUpdate(Some(ResolverUpdate::new([endpoint]))),
                Policy::PickFirst,
            );
            let client = Client::new(channel);
            let call = client.unary(
                Request::new(Empty {}),
                "/t.Svc/Get",
                ProstCodec::<Empty, Empty>::default(),
            );
            let status = rt::timeout(Duration::from_secs(10), call)
                .await
                .expect("the call fails without waiting")
                .unwrap_err();
            assert_eq!(status.code(), Code::Unavailable, "{status:?}");
            assert!(
                status
                    .message()
                    .contains("cannot dial: its transport security cannot be applied"),
                "{status:?}"
            );
            assert_eq!(handshakes.load(Ordering::Relaxed), 0, "no handshake ran");
            drop(listener);
        }
    });
}

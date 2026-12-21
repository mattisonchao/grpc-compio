//! Addresses marked `AltHandshake` under credentials with a handshaker for
//! them: a channel secures them with that handshaker and the rest with TLS,
//! and call credentials run for each attempt once it picked its connection,
//! describing that connection (gRPC C++'s Google default credentials, with
//! ALTS for grpclb and xDS backends).

use crate::certs::Pki;
use crate::common::{self, start};
use crate::handshaker::{ToyClient, ToyServer};

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use grpc_compio::client::lb::{AltHandshake, Policy};
use grpc_compio::client::resolver::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::credentials::{
    AuthType, CallCredentials, ChannelCredentials, RequestInfo, SecurityLevel,
};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::transport::{BoxedIo, ClientHandshaker, Error, Handshaken};
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Reply {
    /// Which backend answered.
    #[prost(string, tag = "1")]
    backend: String,
    /// How the backend saw the connection: `<auth type>`.
    #[prost(string, tag = "2")]
    auth: String,
    /// The `authorization` metadata.
    #[prost(string, tag = "3")]
    authorization: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Empty {}

type Codec = ProstCodec<Empty, Reply>;

/// Answers who it is; `Flaky` fails `UNAVAILABLE` on a backend that
/// `fails`.
struct Backend {
    name: &'static str,
    fails: bool,
}

impl NamedService for Backend {
    const NAME: &'static str = "test.Marked";
}

impl Service for Backend {
    async fn call(&self, call: Call) -> Status {
        let flaky = call.path().ends_with("/Flaky");
        if flaky && self.fails {
            return Status::unavailable("this backend fails");
        }
        let name = self.name;
        Grpc::new(ProstCodec::<Reply, Empty>::default())
            .unary(call, move |req: Request<Empty>| async move {
                let auth = req.auth_info().expect("servers know the auth info");
                Ok(Response::new(Reply {
                    backend: name.to_owned(),
                    auth: format!("{:?}", auth.auth_type()),
                    authorization: req
                        .metadata()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_owned(),
                }))
            })
            .await
    }
}

/// What a [`Recorder`] saw: each attempt's connection.
type Seen = Arc<Mutex<Vec<(AuthType, SecurityLevel)>>>;

/// Records each attempt's connection, and sends a token naming it and the
/// attempt: `Bearer <auth type>-<n>`.
struct Recorder(Seen);

impl CallCredentials for Recorder {
    async fn metadata(&self, info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
        let mut seen = self.0.lock().unwrap();
        seen.push((info.auth_type(), info.security_level()));
        let token = format!("Bearer {}-{}", kind(info.auth_type()), seen.len());
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", token.parse().unwrap());
        Ok(metadata)
    }
}

/// Whether attempts went over both kinds of connection.
fn saw_both(seen: &Seen) -> bool {
    let seen = seen.lock().unwrap();
    let any = |kind| seen.iter().any(|(a, _)| *a == kind);
    any(AuthType::Alts) && any(AuthType::Tls)
}

fn kind(auth: AuthType) -> &'static str {
    match auth {
        AuthType::Alts => "alts",
        AuthType::Tls => "tls",
        _ => "other",
    }
}

/// A resolver that gives one update, then nothing more.
struct Once(Option<ResolverUpdate>);

impl NameResolver for Once {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        match self.0.take() {
            Some(update) => Ok(update),
            None => std::future::pending().await,
        }
    }
}

const RETRY: &str = r#"{"methodConfig": [{"name": [{"service": "test.Marked", "method": "Flaky"}],
    "retryPolicy": {"maxAttempts": 2, "initialBackoff": "0.01s", "maxBackoff": "0.01s",
    "backoffMultiplier": 1, "retryableStatusCodes": ["UNAVAILABLE"]}}]}"#;

/// Two backends: one behind the toy handshaker (marked), one behind TLS.
struct Mixed {
    alts: common::Running,
    tls: common::Running,
    channel: Channel,
    seen: Seen,
    /// How many connections the marked handshaker secured.
    handshakes: Arc<AtomicU32>,
}

async fn mixed() -> Mixed {
    let pki = Pki::new();
    let toy = Server::builder()
        .handshaker_with(|| ToyServer {
            allowed: &["alice"],
        })
        .unwrap();
    let alts = start(
        Backend {
            name: "alts",
            fails: true,
        },
        toy,
    )
    .await;
    let tls_server = Server::builder().tls_config(pki.server()).unwrap();
    let tls = start(
        Backend {
            name: "tls",
            fails: false,
        },
        tls_server,
    )
    .await;
    let seen = Seen::default();
    let handshakes = Arc::new(AtomicU32::new(0));
    let counted = handshakes.clone();
    let recorded = seen.clone();
    let credentials = ChannelCredentials::tls(pki.client())
        .handshaker_for_marked(move || ToyClient {
            name: "alice",
            attempts: counted.clone(),
        })
        .call_credentials_with(move || Recorder(recorded.clone()));
    let template = Endpoint::from_shared(format!("https://{}", tls.addr))
        .unwrap()
        .credentials(credentials)
        .unwrap();
    let update = ResolverUpdate::new([
        ResolvedEndpoint::new([alts.addr]).with_attribute(AltHandshake::default()),
        ResolvedEndpoint::new([tls.addr]),
    ])
    .with_service_config(RETRY);
    let channel = Channel::balanced(template, Once(Some(update)))
        .policy(Policy::RoundRobin)
        .build();
    Mixed {
        alts,
        tls,
        channel,
        seen,
        handshakes,
    }
}

async fn call(channel: &Channel, method: &str) -> Result<Reply, Status> {
    Client::new(channel.clone())
        .unary(
            Request::new(Empty {}),
            &format!("/test.Marked/{method}"),
            Codec::default(),
        )
        .await
        .map(Response::into_inner)
}

#[test]
fn marked_backends_go_over_the_handshaker_and_get_their_own_tokens() {
    rt::test(|| async {
        let m = mixed().await;
        let mut backends = Vec::new();
        for _ in 0..8 {
            let reply = call(&m.channel, "Get").await.unwrap();
            let n = m.seen.lock().unwrap().len();
            let (auth, level) = m.seen.lock().unwrap()[n - 1];
            assert_eq!(level, SecurityLevel::PrivacyAndIntegrity);
            // The attempt's credentials named the connection the call went
            // on, and only that backend got that token.
            let expected = match reply.backend.as_str() {
                "alts" => ("Alts", AuthType::Alts),
                _ => ("Tls", AuthType::Tls),
            };
            assert_eq!((reply.auth.as_str(), auth), expected, "{reply:?}");
            assert_eq!(reply.authorization, format!("Bearer {}-{n}", kind(auth)));
            backends.push(reply.backend);
        }
        assert!(backends.iter().any(|b| b == "alts"), "{backends:?}");
        assert!(backends.iter().any(|b| b == "tls"), "{backends:?}");
        assert_eq!(m.seen.lock().unwrap().len(), 8, "once per call");
        assert!(m.handshakes.load(Ordering::Relaxed) >= 1);
        drop(m.channel);
        m.alts.shutdown().await;
        m.tls.shutdown().await;
    });
}

#[test]
fn a_retry_asks_the_credentials_again_for_its_own_connection() {
    rt::test(|| async {
        let m = mixed().await;
        // Both backends ready, so round robin alternates between them.
        while !saw_both(&m.seen) {
            call(&m.channel, "Get").await.unwrap();
        }
        let mut retried = 0;
        for _ in 0..4 {
            let before = m.seen.lock().unwrap().len();
            // The marked backend fails `Flaky`; the TLS one answers.
            let reply = call(&m.channel, "Flaky").await.unwrap();
            assert_eq!(reply.backend, "tls");
            let seen = m.seen.lock().unwrap()[before..].to_vec();
            if seen.len() == 2 {
                retried += 1;
                assert_eq!(seen[0].0, AuthType::Alts, "the first attempt's");
                assert_eq!(seen[1].0, AuthType::Tls, "the retry's");
                assert_eq!(
                    reply.authorization,
                    format!("Bearer tls-{}", before + 2),
                    "the retry's own token"
                );
            } else {
                assert_eq!(seen.len(), 1);
                assert_eq!(reply.authorization, format!("Bearer tls-{}", before + 1));
            }
        }
        assert!(retried > 0, "a call went to the marked backend first");
        drop(m.channel);
        m.alts.shutdown().await;
        m.tls.shutdown().await;
    });
}

// --- A GOAWAY between the pick and the stream --------------------------------

/// Plaintext credentials that take `delay` on their first ask, and send
/// `Bearer t-<n>` on the n-th.
struct Slow {
    asked: Arc<AtomicUsize>,
    delay: Duration,
}

impl CallCredentials for Slow {
    async fn metadata(&self, _info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
        let n = self.asked.fetch_add(1, Ordering::Relaxed) + 1;
        if n == 1 {
            rt::sleep(self.delay).await;
        }
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", format!("Bearer t-{n}").parse().unwrap());
        Ok(metadata)
    }

    fn requires_transport_security(&self) -> bool {
        false
    }
}

/// An HTTP/2 server whose first connection says GOAWAY (and closes) soon
/// after its handshake, before any call; later connections answer every
/// call OK with an empty message, recording its `authorization`.
async fn goes_away_first(tokens: Rc<RefCell<Vec<String>>>) -> SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        let mut first = true;
        while let Ok((io, _)) = listener.accept().await {
            let tokens = tokens.clone();
            let going = std::mem::take(&mut first);
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(io).await else {
                    return;
                };
                if going {
                    let accepted = rt::timeout(Duration::from_millis(100), conn.accept()).await;
                    assert!(accepted.is_err(), "no call comes before the GOAWAY");
                    conn.abrupt_shutdown(h2::Reason::NO_ERROR);
                    while let Some(Ok(_)) = conn.accept().await {}
                    return;
                }
                while let Some(Ok((request, mut respond))) = conn.accept().await {
                    let token = request.headers().get("authorization");
                    tokens
                        .borrow_mut()
                        .push(token.map_or(String::new(), |v| v.to_str().unwrap().to_owned()));
                    let response = http::Response::builder()
                        .status(200)
                        .header("content-type", "application/grpc")
                        .body(())
                        .unwrap();
                    let Ok(mut send) = respond.send_response(response, false) else {
                        continue;
                    };
                    let _ = send.send_data(common::framed(&[]), false);
                    let mut trailers = http::HeaderMap::new();
                    trailers.insert("grpc-status", "0".parse().unwrap());
                    let _ = send.send_trailers(trailers);
                }
            })
            .detach();
        }
    })
    .detach();
    addr
}

#[test]
fn a_repick_after_goaway_asks_the_credentials_again() {
    rt::test(|| async {
        let tokens = Rc::new(RefCell::new(Vec::new()));
        let addr = goes_away_first(tokens.clone()).await;
        let asked = Arc::new(AtomicUsize::new(0));
        let counted = asked.clone();
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .call_credentials_with(move || Slow {
                asked: counted.clone(),
                delay: Duration::from_millis(400),
            })
            .connect_lazy();
        // The first attempt picks the first connection, which goes away
        // while its credentials run: the call picks again, and asks them
        // again for the new connection.
        Client::new(channel.clone())
            .unary(
                Request::new(Empty {}),
                "/test.Marked/Get",
                ProstCodec::<Empty, Empty>::default(),
            )
            .await
            .unwrap();
        assert_eq!(asked.load(Ordering::Relaxed), 2);
        assert_eq!(*tokens.borrow(), ["Bearer t-2"]);
        channel.shutdown();
    });
}

// --- Configuration errors -----------------------------------------------------

/// A handshaker that never runs.
struct Unused;

impl ClientHandshaker for Unused {
    const AUTH_INFO: grpc_compio::credentials::AuthInfo = grpc_compio::credentials::AuthInfo::ALTS;

    async fn handshake(
        &self,
        _io: BoxedIo,
        _target: &grpc_compio::client::DialTarget,
    ) -> std::io::Result<Handshaken> {
        unreachable!("never dialed")
    }
}

#[test]
fn an_endpoint_has_its_own_handshaker_or_one_for_marked_addresses_not_both() {
    let marked = || ChannelCredentials::insecure().handshaker_for_marked(|| Unused);
    let plain = || Endpoint::from_static("http://127.0.0.1:1");

    // The endpoint's own first, then credentials with one for marked
    // addresses.
    let own = plain().handshaker_with(|| Unused).unwrap();
    let err = own.clone().credentials(marked()).unwrap_err();
    assert!(matches!(err, Error::Config(_)), "{err:?}");
    // Credentials without one replace the endpoint's handshaker, as before.
    own.credentials(ChannelCredentials::insecure()).unwrap();

    // Credentials first, then the endpoint's own.
    let with_marked = plain().credentials(marked()).unwrap();
    let err = with_marked.clone().handshaker_with(|| Unused).unwrap_err();
    assert!(matches!(err, Error::Config(_)), "{err:?}");
    // Credentials without one drop it, and the endpoint may have its own.
    with_marked
        .credentials(ChannelCredentials::insecure())
        .unwrap()
        .handshaker_with(|| Unused)
        .unwrap();

    // Debugging the credentials names the handshaker's auth, no secret.
    let debugged = format!("{:?}", marked());
    assert!(debugged.contains("marked: Some(Handshaker"), "{debugged}");
}

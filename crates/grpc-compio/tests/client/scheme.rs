//! The `:scheme` a call carries: `http`, or `https` over TLS, unless
//! [`Endpoint::http2_scheme`] names another, as gRPC C++'s
//! `GRPC_ARG_HTTP2_SCHEME`. Runs on compio and on compio-sim.

#[cfg(feature = "tls")]
use crate::certs;
use crate::common;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Request, Response, Status};
use http::uri::Scheme;

#[derive(Clone, PartialEq, prost::Message)]
struct Text {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Text, Text>;

/// Answers with the call's scheme.
struct Which;

impl NamedService for Which {
    const NAME: &'static str = "test.Which";
}

impl Service for Which {
    async fn call(&self, call: Call) -> Status {
        let scheme = call.uri().scheme_str().unwrap_or("-").to_owned();
        Grpc::new(Codec::default())
            .unary(call, move |_req| async move {
                Ok(Response::new(Text { text: scheme }))
            })
            .await
    }
}

async fn seen(endpoint: Endpoint) -> String {
    let client = Client::new(endpoint.connect_lazy());
    client
        .unary(
            Request::new(Text::default()),
            "/test.Which/Scheme",
            Codec::default(),
        )
        .await
        .unwrap()
        .into_inner()
        .text
}

#[test]
fn plaintext_sends_http_unless_overridden() {
    rt::test(|| async {
        let server = start(Which, Server::builder()).await;
        let base = || Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        assert_eq!(seen(base()).await, "http");
        assert_eq!(seen(base().http2_scheme(Scheme::HTTPS)).await, "https");
        let custom: Scheme = "grpc".parse().unwrap();
        assert_eq!(seen(base().http2_scheme(custom)).await, "grpc");
        // `None` goes back to the connection's.
        assert_eq!(
            seen(base().http2_scheme(Scheme::HTTPS).http2_scheme(None)).await,
            "http"
        );
        server.shutdown().await;
    });
}

#[cfg(feature = "tls")]
#[test]
fn tls_sends_https_unless_overridden() {
    let pki = certs::Pki::new();
    rt::test(|| {
        let (server_tls, client_tls) = (pki.server(), pki.client());
        async move {
            let server = start(Which, Server::builder().tls_config(server_tls).unwrap()).await;
            // The certificate names 127.0.0.1.
            let base = || {
                Endpoint::from_shared(format!("https://{}", server.addr))
                    .unwrap()
                    .tls_config(client_tls.clone())
                    .unwrap()
            };
            assert_eq!(seen(base()).await, "https");
            // The connection stays TLS; only the pseudo-header changes.
            assert_eq!(seen(base().http2_scheme(Scheme::HTTP)).await, "http");
            server.shutdown().await;
        }
    });
}

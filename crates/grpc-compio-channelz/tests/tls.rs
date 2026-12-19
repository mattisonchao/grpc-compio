//! Channelz reports the TLS session of each connection, on the server and
//! on the client.

use std::cell::RefCell;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

use grpc_compio::channelz::Channelz;
use grpc_compio::client::Endpoint;
use grpc_compio::rt;
use grpc_compio::transport::{
    Certificate, ClientTlsConfig, Identity, Listener, ListenerOptions, Server, ServerTlsConfig,
};
use grpc_compio_channelz::ChannelzClient;
use grpc_compio_channelz::admin::add_admin_services;
use grpc_compio_channelz::pb::{self, GetServersRequest};
use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair, PKCS_ED25519,
};

#[derive(Clone, Default)]
struct Trigger(Rc<RefCell<(bool, Option<Waker>)>>);

impl Trigger {
    fn fire(&self) {
        let mut s = self.0.borrow_mut();
        s.0 = true;
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }

    async fn wait(self) {
        poll_fn(|cx| {
            let mut s = self.0.borrow_mut();
            if s.0 {
                Poll::Ready(())
            } else {
                s.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

struct Pki {
    ca: String,
    server: (String, String),
    client: (String, String),
}

fn key() -> KeyPair {
    KeyPair::generate_for(&PKCS_ED25519).unwrap()
}

fn pki() -> Pki {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(DnType::CommonName, "channelz test CA");
    let ca = CertifiedIssuer::self_signed(params, key()).unwrap();
    let leaf = |names: &[&str]| {
        let params =
            CertificateParams::new(names.iter().map(|n| n.to_string()).collect::<Vec<_>>())
                .unwrap();
        let key = key();
        let cert = params.signed_by(&key, &ca).unwrap();
        (cert.pem(), key.serialize_pem())
    };
    Pki {
        server: leaf(&["localhost", "127.0.0.1"]),
        client: leaf(&["client"]),
        ca: ca.pem(),
    }
}

fn der(pem: &str) -> Vec<u8> {
    let body: String = pem.lines().filter(|l| !l.starts_with("-----")).collect();
    base64_decode(&body)
}

/// A small base64 decoder, so the test needs no other crate.
fn base64_decode(text: &str) -> Vec<u8> {
    let value = |c: u8| match c {
        b'A'..=b'Z' => c - b'A',
        b'a'..=b'z' => c - b'a' + 26,
        b'0'..=b'9' => c - b'0' + 52,
        b'+' => 62,
        _ => 63,
    };
    let bytes: Vec<u8> = text.bytes().filter(|&c| c != b'=').map(value).collect();
    let mut out = Vec::new();
    for chunk in bytes.chunks(4) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, &v)| n | u32::from(v) << (18 - 6 * i));
        out.extend_from_slice(&n.to_be_bytes()[1..chunk.len()]);
    }
    out
}

fn tls_suite(security: &pb::Security) -> (&str, &[u8]) {
    match security.model.as_ref().unwrap() {
        pb::security::Model::Tls(tls) => {
            let name = match tls.cipher_suite.as_ref().unwrap() {
                pb::security::tls::CipherSuite::StandardName(name) => name.as_str(),
                pb::security::tls::CipherSuite::OtherName(name) => name.as_str(),
            };
            (name, &tls.remote_certificate)
        }
        pb::security::Model::Other(_) => panic!("not TLS"),
    }
}

#[test]
fn reports_the_tls_session_on_both_ends() {
    let pki = pki();
    rt::test(|| {
        let server_tls = ServerTlsConfig::new()
            .identity(Identity::from_pem(&pki.server.0, &pki.server.1))
            .client_ca_root(Certificate::from_pem(&pki.ca));
        let client_tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(&pki.ca))
            .identity(Identity::from_pem(&pki.client.0, &pki.client.1));
        let client_der = der(&pki.client.0);
        let server_der = der(&pki.server.0);
        async move {
            let channelz = Channelz::new();
            let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            let stop = Trigger::default();
            let router =
                add_admin_services(Server::builder().tls_config(server_tls).unwrap(), &channelz);
            let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));

            let endpoint = Endpoint::from_shared(format!("https://{addr}"))
                .unwrap()
                .tls_config(client_tls)
                .unwrap()
                .channelz(&channelz);
            let client = ChannelzClient::new(endpoint.connect_lazy());
            client
                .get_servers(GetServersRequest::default())
                .await
                .unwrap();

            // The server's side: the client's certificate.
            let servers = channelz.servers(0, 0).await;
            let sockets = channelz
                .server_sockets(servers.items[0].id.id, 0, 0)
                .unwrap();
            let server_side = channelz.get_socket(sockets.items[0].id).await.unwrap();
            let security = server_side.security.unwrap();
            assert!(security.cipher_suite.starts_with("TLS"), "{security:?}");
            assert_eq!(
                security.remote_certificate.as_deref(),
                Some(&client_der[..])
            );

            // The client's side, over the wire: the server's certificate.
            let channel = &channelz.top_channels(0, 0).await.items[0];
            let sub = channelz
                .get_subchannel(channel.subchannels[0].id)
                .await
                .unwrap();
            let socket = client
                .get_socket(pb::GetSocketRequest {
                    socket_id: i64::try_from(sub.sockets[0].id).unwrap(),
                    summary: false,
                })
                .await
                .unwrap()
                .into_inner()
                .socket
                .unwrap();
            let (suite, remote) = tls_suite(socket.security.as_ref().unwrap());
            assert!(suite.starts_with("TLS"), "{suite}");
            assert_eq!(remote, &server_der[..]);

            stop.fire();
            serving.await.unwrap().unwrap();
        }
    });
}

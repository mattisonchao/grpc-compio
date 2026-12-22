//! Channelz reports the TLS session of each connection, on the server and
//! on the client.

mod common;

use common::{Trigger, der, pki};
use grpc_compio::channelz::Channelz;
use grpc_compio::client::Endpoint;
use grpc_compio::rt;
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio_channelz::ChannelzClient;
use grpc_compio_channelz::admin::add_admin_services;
use grpc_compio_channelz::pb::{self, GetServersRequest};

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
        let server_tls = pki.server_tls();
        let client_tls = pki.client_tls();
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
            let serving = rt::spawn(
                router
                    .listener(listener)
                    .serve_with_shutdown(stop.clone().wait()),
            );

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
            let server_side = channelz.socket_info(sockets.items[0].id).await.unwrap();
            let security = server_side.security.unwrap();
            assert!(security.cipher_suite.starts_with("TLS"), "{security:?}");
            assert_eq!(
                security.remote_certificate.as_deref(),
                Some(&client_der[..])
            );

            // The client's side, over the wire: the server's certificate.
            let channel = &channelz.top_channels(0, 0).await.items[0];
            let sub = channelz
                .subchannel_info(channel.subchannels[0].id)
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

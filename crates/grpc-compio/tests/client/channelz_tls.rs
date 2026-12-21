//! Channelz records the TLS session of a client connection: its socket
//! carries the cipher suite and the server's certificate.

#![cfg(feature = "tls")]

use grpc_compio::channelz::Channelz;
use grpc_compio::client::{Endpoint, GrpcService};
use grpc_compio::server::Server;
use grpc_compio::{Request, Status, rt};

use crate::certs::Pki;
use crate::common::script::{path, script};
use crate::common::start;

/// A call over TLS leaves its connection's socket in channelz with the
/// session's security: a cipher suite, and the certificate the server
/// presented.
#[test]
fn a_tls_connection_reports_its_security_to_channelz() {
    let pki = Pki::new();
    let (server_tls, client_tls) = (pki.server(), pki.client());
    rt::test(|| {
        let (server_tls, client_tls) = (server_tls.clone(), client_tls.clone());
        async move {
            let server = start(
                script(|_| async { Status::ok("") }),
                Server::builder().tls_config(server_tls).unwrap(),
            )
            .await;
            let channelz = Channelz::new();
            let channel = Endpoint::from_shared(format!("https://{}", server.addr))
                .unwrap()
                .tls_config(client_tls)
                .unwrap()
                .channelz(&channelz)
                .connect_lazy();
            let stream = channel
                .call(&path("Secure"), Request::new(()), 1024)
                .await
                .expect("the call opens over TLS");
            stream.close_send();
            while stream.message().await.expect("the call ends OK").is_some() {}

            let top = channelz.top_channels(0, 0).await;
            let [channel_info] = &top.items[..] else {
                panic!("one channel: {:?}", top.items);
            };
            let [subchannel] = &channel_info.subchannels[..] else {
                panic!("one subchannel: {channel_info:?}");
            };
            let subchannel = channelz.subchannel_info(subchannel.id).await.unwrap();
            let [socket] = &subchannel.sockets[..] else {
                panic!("one socket: {subchannel:?}");
            };
            let socket = channelz.socket_info(socket.id).await.unwrap();
            let security = socket.security.expect("the socket has its TLS session");
            assert!(
                security.cipher_suite.starts_with("TLS"),
                "a TLS cipher suite: {}",
                security.cipher_suite
            );
            assert!(
                security.remote_certificate.is_some(),
                "the server presented its certificate"
            );

            channel.close();
            server.shutdown().await;
        }
    });
}

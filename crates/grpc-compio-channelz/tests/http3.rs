//! Channelz over HTTP/3: an HTTP/3 server reports itself and its QUIC
//! connections. On compio only: the deterministic runtime has no UDP.

#![cfg(not(grpc_compio_sim))]

mod common;

use common::{Trigger, pki};
use grpc_compio::channelz::Channelz;
use grpc_compio::client::Endpoint;
use grpc_compio::rt;
use grpc_compio::transport::Server;
use grpc_compio_channelz::ChannelzClient;
use grpc_compio_channelz::admin::add_admin_services;
use grpc_compio_channelz::pb::{GetServerSocketsRequest, GetServersRequest, GetSocketRequest};

#[test]
fn an_http3_server_reports_its_connections() {
    let pki = pki();
    rt::block_on(async {
        let channelz = Channelz::new();
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = socket.local_addr().unwrap();
        let stop = Trigger::default();
        let router = add_admin_services(
            Server::builder().tls_config(pki.server_tls()).unwrap(),
            &channelz,
        );
        let serving = rt::spawn(router.serve_http3_with_socket(socket, stop.clone().wait()));

        let endpoint = Endpoint::from_shared(format!("https://{addr}"))
            .unwrap()
            .http3(true)
            .tls_config(pki.client_tls())
            .unwrap();
        let client = ChannelzClient::new(endpoint.connect_lazy());
        let servers = client
            .get_servers(GetServersRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(servers.server.len(), 1);
        let server = &servers.server[0];
        assert_eq!(server.r#ref.as_ref().unwrap().name, addr.to_string());
        assert_eq!(server.data.as_ref().unwrap().calls_started, 1);

        let sockets = client
            .get_server_sockets(GetServerSocketsRequest {
                server_id: server.r#ref.as_ref().unwrap().server_id,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(sockets.socket_ref.len(), 1);
        let socket = client
            .get_socket(GetSocketRequest {
                socket_id: sockets.socket_ref[0].socket_id,
                summary: false,
            })
            .await
            .unwrap()
            .into_inner()
            .socket
            .unwrap();
        let data = socket.data.unwrap();
        assert_eq!(data.streams_started, 3);
        assert_eq!(data.streams_succeeded, 2);
        assert_eq!(data.messages_received, 3);

        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

//! CSDS over a client watching a fake management server. Runs on compio
//! and on compio-sim.

use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use futures_core::Stream;
use grpc_compio::client::Endpoint;
use grpc_compio::rt;
use grpc_compio::server::{Listener as TcpListener, ListenerOptions, Server};

use super::*;
use crate::client::WatchUpdate;
use crate::pb::envoy::admin::v3::ClientResourceStatus;
use crate::pb::envoy::service::status::v3::ClientStatusRequest;
use crate::pb::envoy::service::status::v3::client_status_discovery_service_client::ClientStatusDiscoveryServiceClient;
use crate::resource::{Listener, ResourceType};
use crate::testing::*;

const L: ResourceType = ResourceType::Listener;

#[test]
fn reports_each_resource() {
    rt::test(|| async {
        let store = std::rc::Rc::new(Store::default());
        store.set(L, "good", listener("good", "r"));
        store.set(L, "bad", bad_listener("bad"));
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut good = client.watch::<Listener>("good");
        let mut bad = client.watch::<Listener>("bad");
        let mut missing = client.watch::<Listener>("missing");
        for w in [&mut good, &mut bad] {
            rt::timeout(WAIT, w.next()).await.unwrap().unwrap();
        }
        // "missing" needs the does-not-exist timer.
        assert!(matches!(
            rt::timeout(WAIT, missing.next()).await.unwrap(),
            Some(WatchUpdate::Error(e)) if e.code() == grpc_compio::Code::NotFound
        ));

        let listener_sock =
            TcpListener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
                .await
                .unwrap();
        let addr = listener_sock.local_addr().unwrap();
        let stop = std::rc::Rc::new(Queue::<()>::default());
        let signal = {
            let stop = stop.clone();
            async move {
                std::future::poll_fn(|cx| stop.poll_pop(cx)).await;
            }
        };
        let serving = rt::spawn(
            Server::builder()
                .add_service(
                    CsdsService::from_scopes([("xds:///svc".to_owned(), client.clone())])
                        .into_server(),
                )
                .serve_with_listener(listener_sock, signal),
        );
        let csds = ClientStatusDiscoveryServiceClient::new(
            Endpoint::from_shared(format!("http://{addr}"))
                .unwrap()
                .connect_lazy(),
        );

        let resp = csds
            .fetch_client_status(ClientStatusRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.config.len(), 1);
        let cfg = &resp.config[0];
        assert_eq!(cfg.client_scope, "xds:///svc");
        assert_eq!(cfg.node.as_ref().unwrap().id, "test-node");
        let by_name = |n: &str| {
            cfg.generic_xds_configs
                .iter()
                .find(|g| g.name == n)
                .unwrap_or_else(|| panic!("{n} in {cfg:?}"))
                .clone()
        };
        let g = by_name("good");
        assert_eq!(g.type_url, L.type_url());
        assert_eq!(g.client_status, ClientResourceStatus::Acked as i32);
        assert!(!g.version_info.is_empty());
        assert_eq!(g.xds_config.unwrap().type_url, L.type_url());
        let b = by_name("bad");
        assert_eq!(b.client_status, ClientResourceStatus::Nacked as i32);
        assert!(b.error_state.unwrap().details.contains("no api_listener"));
        let m = by_name("missing");
        assert_eq!(m.client_status, ClientResourceStatus::DoesNotExist as i32);

        // Without contents, and over the streaming method.
        let tx = std::rc::Rc::new(Queue::<ClientStatusRequest>::default());
        struct Reqs(std::rc::Rc<Queue<ClientStatusRequest>>);
        impl Stream for Reqs {
            type Item = ClientStatusRequest;
            fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                self.0.poll_pop(cx)
            }
        }
        tx.push(ClientStatusRequest {
            exclude_resource_contents: true,
            ..Default::default()
        });
        let mut responses = csds
            .stream_client_status(Reqs(tx.clone()))
            .await
            .unwrap()
            .into_inner();
        let r = rt::timeout(WAIT, responses.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            r.config[0]
                .generic_xds_configs
                .iter()
                .all(|g| g.xds_config.is_none())
        );
        tx.push(ClientStatusRequest::default());
        let r = rt::timeout(WAIT, responses.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            r.config[0]
                .generic_xds_configs
                .iter()
                .any(|g| g.xds_config.is_some())
        );
        tx.close();
        assert!(
            rt::timeout(WAIT, responses.message())
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );

        stop.close();
        let _ = rt::timeout(Duration::from_secs(10), serving).await;
        drop((good, bad, missing, client));
        fake.shutdown().await;
    });
}

/// CSDS joins channelz in the admin services: one call adds both.
#[test]
fn csds_is_an_admin_service() {
    use grpc_compio::channelz::Channelz;
    use grpc_compio_channelz::ChannelzClient;
    use grpc_compio_channelz::admin::AdminServices;
    use grpc_compio_channelz::pb::GetServersRequest;

    rt::test(|| async {
        let store = std::rc::Rc::new(Store::default());
        store.set(L, "good", listener("good", "r"));
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut good = client.watch::<Listener>("good");
        rt::timeout(WAIT, good.next()).await.unwrap().unwrap();

        let channelz = Channelz::new();
        let admin = AdminServices::new(&channelz)
            .add_service(CsdsService::new([client.clone()]).into_server());
        assert_eq!(
            admin.names(),
            [
                "grpc.channelz.v1.Channelz",
                "envoy.service.status.v3.ClientStatusDiscoveryService"
            ]
        );
        let listener_sock =
            TcpListener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
                .await
                .unwrap();
        let addr = listener_sock.local_addr().unwrap();
        let stop = std::rc::Rc::new(Queue::<()>::default());
        let signal = {
            let stop = stop.clone();
            async move {
                std::future::poll_fn(|cx| stop.poll_pop(cx)).await;
            }
        };
        let serving = rt::spawn(
            admin
                .add_to(Server::builder())
                .serve_with_listener(listener_sock, signal),
        );
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();

        let resp = ClientStatusDiscoveryServiceClient::new(channel.clone())
            .fetch_client_status(ClientStatusRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert!(
            resp.config[0]
                .generic_xds_configs
                .iter()
                .any(|g| g.name == "good")
        );
        // The same, through the client helper.
        let entries = super::fetch_client_status(channel.clone()).await.unwrap();
        let good_entry = entries.iter().find(|e| e.name == "good").unwrap();
        assert_eq!(good_entry.status, "ACKED");
        assert!(
            good_entry
                .type_url
                .ends_with("envoy.config.listener.v3.Listener")
        );
        assert_eq!(good_entry.nack, None);
        let servers = ChannelzClient::new(channel)
            .get_servers(GetServersRequest {
                start_server_id: 0,
                max_results: 0,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(servers.server.len(), 1);

        stop.close();
        let _ = rt::timeout(Duration::from_secs(10), serving).await;
        drop((good, client));
        fake.shutdown().await;
    });
}

//! The `:authority` a call carries: the target's by default, the channel's
//! default ([`Endpoint::origin`]) in its place, and a call's own
//! ([`Request::set_authority`]) over both; what the server's handler sees.
//!

use crate::common;

use common::*;
use grpc_compio::client::lb::Policy;
use grpc_compio::client::resolver::ResolverRegistry;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client, GrpcService};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Text {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Text, Text>;

/// Answers with the authority the call named.
struct Who;

impl NamedService for Who {
    const NAME: &'static str = "test.Who";
}

impl Service for Who {
    async fn call(&self, call: Call) -> Status {
        let authority = call.authority().unwrap_or("-").to_owned();
        Grpc::new(Codec::default())
            .unary(call, move |_req| async move {
                Ok(Response::new(Text { text: authority }))
            })
            .await
    }
}

/// The authority the server saw for one call, naming `authority` if given.
async fn seen<S: GrpcService>(client: &Client<S>, authority: Option<&str>) -> String {
    let mut req = Request::new(Text::default());
    if let Some(authority) = authority {
        req.set_authority(authority.parse().unwrap());
    }
    client
        .unary(req, "/test.Who/Am", Codec::default())
        .await
        .unwrap()
        .into_inner()
        .text
}

#[test]
fn the_target_is_the_authority_by_default() {
    rt::test(|| async {
        let server = start(Who, Server::builder()).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let client = Client::new(endpoint.connect_lazy());
        assert_eq!(seen(&client, None).await, server.addr.to_string());
        drop(client);
        server.shutdown().await;
    });
}

#[test]
fn the_channel_default_replaces_the_target() {
    rt::test(|| async {
        let server = start(Who, Server::builder()).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .origin("http://api.example.com".parse().unwrap());
        let client = Client::new(endpoint.connect_lazy());
        for _ in 0..3 {
            assert_eq!(seen(&client, None).await, "api.example.com");
        }
        drop(client);
        server.shutdown().await;
    });
}

#[test]
fn a_call_overrides_the_channel_for_itself_only() {
    rt::test(|| async {
        let server = start(Who, Server::builder()).await;
        let plain = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let named = plain
            .clone()
            .origin("http://api.example.com".parse().unwrap());
        for endpoint in [plain, named] {
            let client = Client::new(endpoint.connect_lazy());
            let channel_default = seen(&client, None).await;
            assert_eq!(
                seen(&client, Some("tenant-a.example:8443")).await,
                "tenant-a.example:8443"
            );
            assert_eq!(seen(&client, Some("[::1]:9")).await, "[::1]:9");
            // The next call is back to the channel's.
            assert_eq!(seen(&client, None).await, channel_default);
        }
        server.shutdown().await;
    });
}

#[test]
fn a_resolved_channel_takes_the_template_authority() {
    rt::test(|| async {
        let server = start(Who, Server::builder()).await;
        let target = format!("ipv4:{}", server.addr);
        let registry = ResolverRegistry::new();
        // Its first address by default, as gRPC.
        let channel = Channel::from_target(&target).unwrap();
        let client = Client::new(channel);
        assert_eq!(seen(&client, None).await, server.addr.to_string());
        drop(client);
        // The template's authority otherwise.
        let channel = Channel::from_target_with(&target, &registry, Policy::RoundRobin, |e| {
            e.origin("http://lb.example".parse().unwrap())
        })
        .unwrap();
        let client = Client::new(channel);
        assert_eq!(seen(&client, None).await, "lb.example");
        assert_eq!(seen(&client, Some("one.example")).await, "one.example");
        drop(client);
        server.shutdown().await;
    });
}

#[test]
fn a_balanced_list_names_each_call_by_its_override() {
    rt::test(|| async {
        let a = start(Who, Server::builder()).await;
        let b = start(Who, Server::builder()).await;
        let channel = Channel::balance_list([
            Endpoint::from_shared(format!("http://{}", a.addr))
                .unwrap()
                .origin("http://pool.example".parse().unwrap()),
            Endpoint::from_shared(format!("http://{}", b.addr))
                .unwrap()
                .origin("http://pool.example".parse().unwrap()),
        ]);
        let client = Client::new(channel);
        for _ in 0..4 {
            assert_eq!(seen(&client, None).await, "pool.example");
            assert_eq!(seen(&client, Some("x.example")).await, "x.example");
        }
        drop(client);
        a.shutdown().await;
        b.shutdown().await;
    });
}

#[test]
fn an_origin_without_an_authority_changes_nothing_and_the_old_name_still_works() {
    rt::test(|| async {
        let server = start(Who, Server::builder()).await;
        let plain = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        // A URI with a path only has no authority to take.
        let unchanged = plain.clone().origin("/only/a/path".parse().unwrap());
        let client = Client::new(unchanged.connect_lazy());
        assert_eq!(seen(&client, None).await, server.addr.to_string());
        drop(client);
        // The 0.12 name sets the authority as `origin` does.
        #[allow(deprecated)]
        let old = plain.authority("old.example".parse().unwrap());
        let client = Client::new(old.connect_lazy());
        assert_eq!(seen(&client, None).await, "old.example");
        drop(client);
        server.shutdown().await;
    });
}

//! The `user-agent` a call carries: [`Endpoint::user_agent`] before
//! grpc-compio's own, [`Endpoint::user_agent_suffix`] after it, and
//! [`Endpoint::surface_user_agent`] leaving grpc-compio's out, as gRPC C++'s
//! primary, secondary and surface user agents. Runs on compio and on
//! compio-sim.

use crate::common;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client};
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

const OURS: &str = concat!("grpc-compio/", env!("CARGO_PKG_VERSION"));

/// Answers with the call's user agent, or `-` without one.
struct Agent;

impl NamedService for Agent {
    const NAME: &'static str = "test.Agent";
}

impl Service for Agent {
    async fn call(&self, call: Call) -> Status {
        let agent = call
            .headers()
            .get("user-agent")
            .map_or("-", |v| v.to_str().unwrap())
            .to_owned();
        Grpc::new(Codec::default())
            .unary(call, move |_req| async move {
                Ok(Response::new(Text { text: agent }))
            })
            .await
    }
}

/// The user agent the server saw for a call through `endpoint`, the call
/// itself carrying `own` if given.
async fn seen(endpoint: Endpoint, own: Option<&'static str>) -> String {
    let client = Client::new(endpoint.connect_lazy());
    let mut req = Request::new(Text::default());
    if let Some(own) = own {
        req.metadata_mut()
            .insert("user-agent", own.parse().unwrap());
    }
    client
        .unary(req, "/test.Agent/Get", Codec::default())
        .await
        .unwrap()
        .into_inner()
        .text
}

#[test]
fn prefix_ours_and_suffix_in_order() {
    rt::test(|| async {
        let server = start(Agent, Server::builder()).await;
        let base = || Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        assert_eq!(seen(base(), None).await, OURS);
        let prefix = base().user_agent("app/1.0").unwrap();
        assert_eq!(seen(prefix.clone(), None).await, format!("app/1.0 {OURS}"));
        let both = prefix.user_agent_suffix("lib/2.0 (x)").unwrap();
        assert_eq!(
            seen(both.clone(), None).await,
            format!("app/1.0 {OURS} lib/2.0 (x)")
        );
        // Without ours, the other two remain, in either order of setting.
        let hidden = both.surface_user_agent(false);
        assert_eq!(seen(hidden.clone(), None).await, "app/1.0 lib/2.0 (x)");
        let suffix_only = base()
            .surface_user_agent(false)
            .user_agent_suffix("lib/2.0")
            .unwrap();
        assert_eq!(seen(suffix_only, None).await, "lib/2.0");
        // Turning it back on puts it back between them.
        let shown = hidden.surface_user_agent(true);
        assert_eq!(
            seen(shown, None).await,
            format!("app/1.0 {OURS} lib/2.0 (x)")
        );
        // An empty part is left out, with no stray spaces.
        let empty = base()
            .user_agent("")
            .unwrap()
            .user_agent_suffix("")
            .unwrap();
        assert_eq!(seen(empty, None).await, OURS);
        server.shutdown().await;
    });
}

#[test]
fn nothing_to_send_leaves_only_the_calls_own() {
    rt::test(|| async {
        let server = start(Agent, Server::builder()).await;
        let base = || Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let none = base().surface_user_agent(false);
        assert_eq!(seen(none.clone(), Some("call/3")).await, "call/3");
        // The call's own goes first when the channel has one too.
        let prefix = base().user_agent("app/1.0").unwrap();
        assert_eq!(
            seen(prefix, Some("call/3")).await,
            format!("call/3 app/1.0 {OURS}")
        );
        // With nothing at all, h2 sends no user-agent.
        assert_eq!(seen(none, None).await, "-");
        server.shutdown().await;
    });
}

#[test]
fn a_part_that_is_no_header_value_is_an_error() {
    let base = || Endpoint::from_static("http://127.0.0.1:1");
    let prefix = base().user_agent("bad\nagent").unwrap_err();
    assert!(
        prefix.to_string().contains("invalid user agent"),
        "{prefix}"
    );
    let suffix = base().user_agent_suffix("bad\0agent").unwrap_err();
    assert!(
        suffix.to_string().contains("invalid user agent"),
        "{suffix}"
    );
}

//! Each credential on real calls: an in-process server with local
//! credentials (private, so tokens are sent), and fake token servers.
//!

use std::cell::RefCell;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

use grpc_compio::client::{Channel, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::credentials::{CallCredentials, ChannelCredentials};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, Listener, NamedService, Server, Service};
use grpc_compio::{Code, Request, Response, Status};
use grpc_compio_google::{
    ComputeEngineCredentials, DefaultCredentials, ExternalAccountCredentials, IamCredentials,
    IdentityTokenCredentials, RefreshTokenCredentials, ServiceAccountJwtAccessCredentials,
    StsCredentials, StsOptions,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone, PartialEq, prost::Message)]
struct Reply {
    /// `name: value` for each credentials header the call carried.
    #[prost(string, repeated, tag = "1")]
    headers: Vec<String>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Empty {}

/// Answers with the credentials headers the call carried.
#[derive(Clone, Default)]
struct Echo;

impl NamedService for Echo {
    const NAME: &'static str = "test.Echo";
}

impl Service for Echo {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(ProstCodec::<Reply, Empty>::default())
            .unary(call, |req: Request<Empty>| async move {
                let headers = [
                    "authorization",
                    "x-goog-iam-authorization-token",
                    "x-goog-iam-authority-selector",
                ]
                .iter()
                .flat_map(|name| {
                    req.metadata()
                        .get_all(*name)
                        .iter()
                        .map(move |v| format!("{name}: {}", v.to_str().unwrap()))
                        .collect::<Vec<_>>()
                })
                .collect();
                Ok(Response::new(Reply { headers }))
            })
            .await
    }
}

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

/// Calls `test.Echo/Get` once through a fresh in-process server, with
/// `credentials`.
async fn echo<C: CallCredentials + Clone + Send + Sync>(
    credentials: C,
) -> Result<Vec<String>, Status> {
    let (listener, endpoint) = Listener::in_process();
    let stop = Trigger::default();
    let mut server = Server::builder().local_credentials(true);
    let serving = rt::spawn(
        server
            .add_service(Echo)
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    let channel: Channel = endpoint
        .credentials(ChannelCredentials::local().call_credentials(credentials))
        .unwrap()
        .connect_lazy();
    let reply = Client::new(channel)
        .unary(
            Request::new(Empty {}),
            "/test.Echo/Get",
            ProstCodec::<Empty, Reply>::default(),
        )
        .await
        .map(|r| r.into_inner().headers);
    stop.fire();
    serving.await.unwrap().unwrap();
    reply
}

/// A one-response-per-connection HTTP server answering `body` (JSON), with
/// `Metadata-Flavor: Google`.
async fn token_server(body: &'static str) -> (http::Uri, rt::JoinHandle<()>) {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let serving = rt::spawn(async move {
        let mut tasks = Vec::new();
        while let Ok((mut stream, _)) = listener.accept().await {
            tasks.push(rt::spawn(async move {
                // Every request here fits in one read, and none has a body
                // that matters.
                let mut buf = [0u8; 8192];
                let _ = stream.read(&mut buf).await;
                let response = format!(
                    "HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            }));
        }
    });
    (uri, serving)
}

const TOKEN: &str = r#"{"access_token":"at","expires_in":3600}"#;
const AUTHORIZED_USER: &str =
    r#"{"type":"authorized_user","client_id":"c","client_secret":"s","refresh_token":"r"}"#;

#[test]
fn compute_engine_refresh_sts_and_external_account_tokens_reach_the_server() {
    rt::test(|| async {
        let (uri, _serving) = token_server(TOKEN).await;
        let expected = vec!["authorization: Bearer at".to_owned()];
        let compute = ComputeEngineCredentials::new().metadata_server(uri.clone());
        assert_eq!(echo(compute).await.unwrap(), expected);
        let refresh = RefreshTokenCredentials::from_json(AUTHORIZED_USER)
            .unwrap()
            .token_uri(uri.clone());
        assert_eq!(echo(refresh).await.unwrap(), expected);
        let subject = std::env::temp_dir().join(format!("gcg-calls-{}", std::process::id()));
        rt::on_the_real_disk(|| std::fs::write(&subject, "s").unwrap());
        let sts = StsCredentials::new(StsOptions::new(uri.clone(), &subject, "t")).unwrap();
        assert_eq!(echo(sts).await.unwrap(), expected);
        let external = ExternalAccountCredentials::from_json(
            serde_json::json!({
                "type": "external_account",
                "audience": "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/q",
                "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
                "token_url": uri.to_string(),
                "credential_source": {"file": subject},
            })
            .to_string(),
        )
        .unwrap();
        assert_eq!(echo(external).await.unwrap(), expected);
        let default = DefaultCredentials::builder()
            .credentials_file(None)
            .well_known_file(None)
            .metadata_server(uri.clone())
            .build()
            .await
            .unwrap();
        assert_eq!(echo(default).await.unwrap(), expected);
    });
}

#[test]
fn identity_tokens_reach_the_server() {
    rt::test(|| async {
        // {"exp":99999999999}
        let (uri, _serving) = token_server("e30.eyJleHAiOjk5OTk5OTk5OTk5fQ.c2ln").await;
        let identity = IdentityTokenCredentials::new("aud").metadata_server(uri);
        assert_eq!(
            echo(identity).await.unwrap(),
            ["authorization: Bearer e30.eyJleHAiOjk5OTk5OTk5OTk5fQ.c2ln"]
        );
    });
}

#[test]
fn jwt_and_iam_credentials_reach_the_server() {
    rt::test(|| async {
        let key = serde_json::json!({
            "type": "service_account",
            "private_key_id": "k",
            "private_key": include_str!("data/test-key.pem"),
            "client_email": "sa@test",
        });
        let jwt = ServiceAccountJwtAccessCredentials::from_json(key.to_string()).unwrap();
        let headers = echo(jwt).await.unwrap();
        assert_eq!(headers.len(), 1);
        assert!(
            headers[0].starts_with("authorization: Bearer ey"),
            "{headers:?}"
        );
        let iam = IamCredentials::new("tok", "sel").unwrap();
        assert_eq!(
            echo(iam).await.unwrap(),
            [
                "x-goog-iam-authorization-token: tok",
                "x-goog-iam-authority-selector: sel"
            ]
        );
    });
}

#[test]
fn a_failed_fetch_fails_the_call_unavailable() {
    rt::test(|| async {
        let (uri, _serving) = token_server("{}").await;
        let status = echo(ComputeEngineCredentials::new().metadata_server(uri))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert!(
            status.message().contains("access_token"),
            "{}",
            status.message()
        );
    });
}

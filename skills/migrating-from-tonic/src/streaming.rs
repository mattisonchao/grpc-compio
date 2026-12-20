//! The four kinds of call, from the client's side.
//!
//! | tonic | grpc-compio |
//! |---|---|
//! | `let mut client = EchoClient::connect(..)` (calls take `&mut self`) | `let client = ..` (calls take `&self`, so several can run at once) |
//! | `tokio::sync::mpsc` + `tokio_stream::wrappers::ReceiverStream` | `futures_channel::mpsc`, whose receiver is a `Stream` |
//! | `tokio_stream::iter(..)` | `futures_util::stream::iter(..)` |
//! | `stream.message().await?` or `StreamExt::next` | the same |

use futures_channel::mpsc;
use futures_util::stream;
use grpc_compio::Request;
use grpc_compio::server::Server;

use crate::echo::EchoService;
use crate::pb::EchoRequest;
use crate::pb::echo_client::EchoClient;
use crate::pb::echo_server::EchoServer;
use crate::serve::with_server;

fn request(message: &str) -> EchoRequest {
    EchoRequest {
        message: message.to_owned(),
    }
}

/// Makes one call of each kind and checks the answers.
///
/// # Errors
///
/// If a call fails or answers something else.
pub async fn run() -> crate::Result {
    let router = Server::builder().add_service(EchoServer::new(EchoService::default()));
    with_server(router, |addr| async move {
        let client = EchoClient::connect(format!("http://{addr}")).await?;

        // Unary.
        let reply = client.unary_echo(request("hello")).await?;
        assert_eq!(reply.into_inner().message, "hello");

        // Server streaming: read until the stream ends.
        let mut words = client
            .server_streaming_echo(request("one two three"))
            .await?
            .into_inner();
        let mut got = Vec::new();
        while let Some(word) = words.message().await? {
            got.push(word.message);
        }
        assert_eq!(got, ["one", "two", "three"]);

        // Client streaming: any stream of requests.
        let requests = stream::iter([request("a"), request("b"), request("c")]);
        let reply = client.client_streaming_echo(Request::new(requests)).await?;
        assert_eq!(reply.into_inner().message, "a b c");

        // Bidirectional, ping-pong: send one, read its answer, send the next.
        // The channel's receiver is the request stream, as tonic code uses
        // `ReceiverStream::new(rx)`.
        let (tx, rx) = mpsc::unbounded();
        tx.unbounded_send(request("ping 1"))?;
        let mut replies = client
            .bidirectional_streaming_echo(Request::new(rx))
            .await?
            .into_inner();
        for n in 1..=3 {
            let reply = replies.message().await?.ok_or("the server ended early")?;
            assert_eq!(reply.message, format!("ping {n}"));
            if n < 3 {
                tx.unbounded_send(request(&format!("ping {}", n + 1)))?;
            }
        }
        // Dropping the sender ends the requests; the server then ends the call.
        drop(tx);
        assert!(replies.message().await?.is_none());
        crate::Result::Ok(())
    })
    .await?
}

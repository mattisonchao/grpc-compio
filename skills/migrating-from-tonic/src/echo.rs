//! The echo service every example serves.
//!
//! The same code as a tonic service, except for what it doesn't need: no
//! `#[tonic::async_trait]` (the trait uses `async fn`), no `Send + Sync +
//! 'static` bound, so per-core state is a `Cell` rather than an
//! `AtomicU64` or an `Arc<Mutex<..>>`, and response streams that aren't
//! `Send` either.

use std::cell::Cell;

use futures_util::stream::{self, LocalBoxStream, StreamExt};
use grpc_compio::codec::Streaming;
use grpc_compio::{Request, Response, Status};

use crate::pb::echo_server::Echo;
use crate::pb::{EchoRequest, EchoResponse};

/// Answers every call with the message it got, and counts the calls.
#[derive(Debug, Default)]
pub struct EchoService {
    calls: Cell<u64>,
}

impl EchoService {
    /// The calls this service answered: one count per core, since each
    /// core has its own service.
    pub fn calls(&self) -> u64 {
        self.calls.get()
    }

    fn count(&self) {
        self.calls.set(self.calls.get() + 1);
    }
}

fn reply(message: impl Into<String>) -> EchoResponse {
    EchoResponse {
        message: message.into(),
    }
}

impl Echo for EchoService {
    async fn unary_echo(
        &self,
        request: Request<EchoRequest>,
    ) -> Result<Response<EchoResponse>, Status> {
        self.count();
        Ok(Response::new(reply(request.into_inner().message)))
    }

    // tonic: `type ServerStreamingEchoStream = Pin<Box<dyn Stream<..> + Send>>`.
    // Here any `'static` stream will do, `Send` or not.
    type ServerStreamingEchoStream = stream::Iter<std::vec::IntoIter<Result<EchoResponse, Status>>>;

    async fn server_streaming_echo(
        &self,
        request: Request<EchoRequest>,
    ) -> Result<Response<Self::ServerStreamingEchoStream>, Status> {
        self.count();
        let words: Vec<_> = request
            .into_inner()
            .message
            .split_whitespace()
            .map(|word| Ok(reply(word)))
            .collect();
        Ok(Response::new(stream::iter(words)))
    }

    async fn client_streaming_echo(
        &self,
        request: Request<Streaming<EchoRequest>>,
    ) -> Result<Response<EchoResponse>, Status> {
        self.count();
        let mut requests = request.into_inner();
        let mut words = Vec::new();
        while let Some(request) = requests.message().await? {
            words.push(request.message);
        }
        Ok(Response::new(reply(words.join(" "))))
    }

    type BidirectionalStreamingEchoStream = LocalBoxStream<'static, Result<EchoResponse, Status>>;

    async fn bidirectional_streaming_echo(
        &self,
        request: Request<Streaming<EchoRequest>>,
    ) -> Result<Response<Self::BidirectionalStreamingEchoStream>, Status> {
        self.count();
        let replies = request
            .into_inner()
            .map(|request| request.map(|request| reply(request.message)));
        // `boxed_local`, where tonic code has `Box::pin(..)` of a `Send` stream.
        Ok(Response::new(replies.boxed_local()))
    }
}

//! The grpc-web adapter a server takes.

use grpc_compio::server::{Adapt, HttpAdapter};
use http::HeaderMap;
use http::header::{CONTENT_LENGTH, CONTENT_TYPE};

use crate::content_type::WebContentType;
use crate::cors::{Cors, Decision};
use crate::translator::WebTranslator;

/// Serves grpc-web calls as gRPC calls, with CORS: give it to
/// [`Server::http_adapter`](grpc_compio::server::Server::http_adapter).
///
/// A request with a grpc-web content type (`application/grpc-web`,
/// `application/grpc-web-text`, with or without `+proto`) becomes a gRPC
/// call to the same service: its body is decoded (base64 for `-text`),
/// and the response goes back in the request's content type, with the
/// trailers as the last frame of the body. A Trailers-Only answer keeps
/// its status in the headers. Other requests are served as they are.
///
/// Browsers mostly send grpc-web over HTTP/1.1: turn it on with
/// [`Server::accept_http1`](grpc_compio::server::Server::accept_http1)
/// (the `http1` feature, on by default). grpc-web over HTTP/2 works
/// without it.
///
/// CORS is on, letting any origin call ([`Cors::new`]); narrow it with
/// [`cors`](Self::cors).
///
/// ```no_run
/// use grpc_compio::server::Server;
/// use grpc_compio_web::{Cors, GrpcWebLayer};
///
/// # async fn run<S>(greeter: S) -> Result<(), grpc_compio::transport::Error>
/// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
/// Server::builder().listen("[::]:8080".parse().unwrap())
///     .accept_http1(true)
///     .http_adapter(GrpcWebLayer::new().cors(Cors::new().allow_origins(["https://app.example.com"])))
///     .add_service(greeter)
///     .serve()
///     .await
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct GrpcWebLayer {
    cors: Option<Cors>,
}

impl Default for GrpcWebLayer {
    fn default() -> Self {
        GrpcWebLayer::new()
    }
}

impl GrpcWebLayer {
    /// grpc-web with CORS letting any origin call.
    pub fn new() -> Self {
        GrpcWebLayer {
            cors: Some(Cors::new()),
        }
    }

    /// The CORS settings; `None` turns CORS off (no preflight answers, no
    /// CORS headers), for a server only same-origin pages or proxies call.
    pub fn cors(mut self, cors: impl Into<Option<Cors>>) -> Self {
        self.cors = cors.into();
        self
    }
}

impl HttpAdapter for GrpcWebLayer {
    fn adapt(&self, head: &mut http::request::Parts) -> Adapt {
        let decision = match &self.cors {
            Some(cors) => cors.decide(head),
            None => Decision::SameOrigin,
        };
        let cors = match decision {
            Decision::Answer(response) => return Adapt::Respond(response),
            Decision::Allowed(headers) => headers,
            Decision::SameOrigin => HeaderMap::new(),
        };
        let Some(content_type) = head
            .headers
            .get(CONTENT_TYPE)
            .and_then(WebContentType::parse)
        else {
            return Adapt::Pass;
        };
        head.headers.insert(CONTENT_TYPE, content_type.grpc());
        // The body's length changes with base64; gRPC doesn't need it.
        head.headers.remove(CONTENT_LENGTH);
        Adapt::Translate(Box::new(WebTranslator::new(content_type, cors)))
    }
}

#[cfg(test)]
mod tests;

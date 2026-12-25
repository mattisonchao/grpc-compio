//! An [`HttpServer`](super::HttpServer)'s connections: each request is
//! checked, routed and answered by its service, on hyper through the
//! HTTP/1.1 connection loop the gRPC server's grpc-web uses too.

use std::future::{Future, ready};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use bytes::{Bytes, BytesMut};
use http::{Request, Response, StatusCode};
use http_body::{Body, Frame, SizeHint};
use hyper::body::Incoming;
use tokio::io::{AsyncRead, AsyncWrite};

use super::auth::{refusal, status_only};
use super::{HttpBody, HttpBodyError, HttpRoutes};
use crate::Status;
use crate::server::RequestHead;
use crate::server::builder::{Config, SlotRoutes};
use crate::server::http1::{self, Exchanges, Flight, Peer, request_uri};
use crate::server::shutdown::Watch;
use crate::service::panic_message;

/// Serves the requests of one connection to the services of `routes`,
/// until the client closes it, it fails, it idles out, or the server shuts
/// down. The caller closes the connection.
pub(in crate::server) async fn serve_connection<I>(
    io: I,
    peer: Peer<'_>,
    routes: &Rc<SlotRoutes>,
    config: &Config,
    goaway: &Watch,
) where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let http = routes
        .http
        .as_ref()
        .expect("only an HttpServer's connections come here");
    let remote = peer.info.remote;
    let make = |exchanges| Requests {
        peer,
        routes,
        http,
        exchanges,
    };
    http1::serve_with(io, BytesMut::new(), remote, routes, config, goaway, make).await;
}

/// Why a request got no answer: the shutdown's grace passed while its
/// service answered, or the server began to shut down as it came. hyper
/// closes the connection.
#[derive(Debug, thiserror::Error)]
#[error("the server is shutting down")]
struct Unanswered;

/// The requests of one connection, as hyper's service.
struct Requests<'a> {
    peer: Peer<'a>,
    routes: &'a Rc<SlotRoutes>,
    http: &'a Rc<HttpRoutes>,
    exchanges: Exchanges,
}

type Answer = Pin<Box<dyn Future<Output = Result<Response<Outgoing>, Unanswered>>>>;

impl hyper::service::Service<Request<Incoming>> for Requests<'_> {
    type Response = Response<Outgoing>;
    type Error = Unanswered;
    type Future = Answer;

    fn call(&self, request: Request<Incoming>) -> Answer {
        // In flight until hyper has all of the response.
        let flight = self.exchanges.start();
        let (mut parts, body) = request.into_parts();
        let body = HttpBody::received(body, self.exchanges.clone());
        if self.exchanges.closing() {
            // coverage: unreachable (hyper hands a head over in the poll that reads it, and reads none once the shutdown cut the reads or turned keep-alive off)
            return Box::pin(ready(Err(Unanswered)));
        }
        parts.uri = request_uri(parts.uri, &parts.headers);
        // An HttpServer has no handshaker, so nothing else to add from one.
        parts.extensions.insert(self.peer.info);
        #[cfg(feature = "tls")]
        if let Some(certs) = self.peer.certs {
            parts
                .extensions
                .insert(crate::request::PeerCertificates(certs.clone()));
        }
        let filtered = self.routes.filter(self.peer.filter, &parts);
        let answering = answer(
            self.http.clone(),
            self.routes.clone(),
            parts,
            body,
            filtered,
        );
        let stop = self.routes.stop.watch();
        Box::pin(async move {
            match stop.until(answering).await {
                Some(answer) => Ok(answer.map(|body| Outgoing {
                    body,
                    _flight: flight,
                })),
                None => {
                    tracing::debug!("the shutdown's grace passed: a request goes unanswered");
                    Err(Unanswered)
                }
            }
        })
    }
}

/// The answer to one request: the connection's filter and the
/// authentication check first, then the service of its path, if any.
async fn answer(
    http: Rc<HttpRoutes>,
    routes: Rc<SlotRoutes>,
    mut parts: http::request::Parts,
    body: HttpBody,
    filtered: Result<(), Status>,
) -> Response<HttpBody> {
    let path = parts.uri.path().to_owned();
    let checked = async {
        if let Err(status) = filtered {
            tracing::debug!(path, %status, "request refused by the connection's filter");
            return refusal(&status);
        }
        if let Some(check) = &http.authenticate
            && let Err(status) = check.authenticate(&mut RequestHead::new(&mut parts)).await
        {
            tracing::debug!(path, %status, "request refused by authenticate");
            return refusal(&status);
        }
        match http.find(&path) {
            Some(service) => service.call(Request::from_parts(parts, body)).await,
            None => status_only(StatusCode::NOT_FOUND),
        }
    };
    match (CatchPanic(Box::pin(checked))).await {
        Ok(answer) => answer,
        Err(payload) => {
            let message = panic_message(payload.as_ref()).to_owned();
            let propagate = routes.service_panicked(payload);
            // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
            tracing::error!(
                path,
                panic = message,
                propagate,
                "an HTTP service panicked; the request was answered 500",
            );
            status_only(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

/// A future whose panic is its output, as a handler's is in
/// [`call`](crate::server::Call).
struct CatchPanic<'a, T>(Pin<Box<dyn Future<Output = T> + 'a>>);

impl<T> Future for CatchPanic<'_, T> {
    type Output = Result<T, Box<dyn std::any::Any + Send>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match catch_unwind(AssertUnwindSafe(|| self.0.as_mut().poll(cx))) {
            Ok(Poll::Ready(value)) => Poll::Ready(Ok(value)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

/// A response body as hyper writes it. Its request is in flight until
/// hyper is done with it.
struct Outgoing {
    body: HttpBody,
    _flight: Flight,
}

impl Body for Outgoing {
    type Data = Bytes;
    type Error = HttpBodyError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, HttpBodyError>>> {
        self.body
            .poll_data(cx)
            .map(|data| data.map(|data| data.map(Frame::data)))
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        match self.body.size_hint() {
            Some(len) => SizeHint::with_exact(len),
            None => SizeHint::default(),
        }
    }
}

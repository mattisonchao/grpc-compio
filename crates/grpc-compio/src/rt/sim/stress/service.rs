//! The stress service: `grpc.sim.Stress`.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::Bytes;
use futures_core::Stream;

use super::codec::RawCodec;
use super::message::{Numbered, Seen, parse, parse_quad, quad};
use crate::codec::Streaming;
use crate::metadata::MetadataMap;
use crate::server::{Call, Grpc, NamedService, Service};
use crate::{Response, Status, rt};

pub(super) const BIDI: &str = "/grpc.sim.Stress/Bidi";
pub(super) const CLIENT_STREAM: &str = "/grpc.sim.Stress/ClientStream";
pub(super) const SERVER_STREAM: &str = "/grpc.sim.Stress/ServerStream";

/// The metadata that asks the server to read slowly: microseconds between
/// reads.
pub(super) const READ_DELAY: &str = "x-sim-stress-read-delay-us";

/// The stress service, `grpc.sim.Stress`, for [`Stress`](super::Stress):
/// it echoes bidirectional streams, checks client streams and sends
/// numbered server streams.
pub fn service() -> StressService {
    StressService
}

/// What [`service`] returns.
#[derive(Debug, Clone, Copy, Default)]
pub struct StressService;

impl NamedService for StressService {
    const NAME: &'static str = "grpc.sim.Stress";
}

fn read_delay(metadata: &MetadataMap) -> Duration {
    let micros = metadata
        .get(READ_DELAY)
        .and_then(|v| v.to_str().ok()?.parse().ok())
        .unwrap_or(0);
    Duration::from_micros(micros)
}

impl Service for StressService {
    async fn call(&self, call: Call) -> Status {
        let path = call.path().to_owned();
        let mut grpc = Grpc::new(RawCodec);
        match path.as_str() {
            BIDI => {
                grpc.streaming(call, |request| async move {
                    let delay = read_delay(request.metadata());
                    Ok(Response::new(Echo::new(request.into_inner(), delay)))
                })
                .await
            }
            CLIENT_STREAM => {
                grpc.client_streaming(call, |request| async move {
                    let delay = read_delay(request.metadata());
                    let mut messages = request.into_inner();
                    let mut seen = Seen::default();
                    while let Some(message) = messages.message().await? {
                        seen.see(parse(message)?.1);
                        if !delay.is_zero() {
                            rt::sleep(delay).await;
                        }
                    }
                    let summary = [seen.received, seen.gaps(), seen.duplicated, seen.reordered];
                    Ok(Response::new(quad(summary)))
                })
                .await
            }
            SERVER_STREAM => {
                grpc.server_streaming(call, |request| async move {
                    let [stream, count, size, _] = parse_quad(request.into_inner())?;
                    let size = usize::try_from(size).unwrap_or(usize::MAX);
                    Ok(Response::new(Oks(Numbered::new(stream, count, size))))
                })
                .await
            }
            _ => Status::unimplemented(format!("grpc.sim.Stress has no method {path}")),
        }
    }
}

/// Every item of `S`, as a response item.
struct Oks<S>(S);

impl<S: Stream + Unpin> Stream for Oks<S> {
    type Item = Result<S::Item, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.0).poll_next(cx).map(|item| item.map(Ok))
    }
}

/// The request messages of a bidirectional stream, echoed back, read one
/// every `delay`.
struct Echo {
    requests: Streaming<Bytes>,
    delay: Duration,
    /// The wait before the next read, until it is over.
    waiting: Option<Pin<Box<dyn Future<Output = ()>>>>,
    /// The wait before the next read is over.
    waited: bool,
}

impl Echo {
    fn new(requests: Streaming<Bytes>, delay: Duration) -> Self {
        Self {
            requests,
            delay,
            waiting: None,
            waited: false,
        }
    }
}

impl Stream for Echo {
    type Item = Result<Bytes, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if !self.delay.is_zero() && !self.waited {
            let delay = self.delay;
            let waiting = self
                .waiting
                .get_or_insert_with(|| Box::pin(rt::sleep(delay)));
            ready!(waiting.as_mut().poll(cx));
            // A finished wait is never polled again.
            self.waiting = None;
            self.waited = true;
        }
        let item = ready!(Pin::new(&mut self.requests).poll_next(cx));
        self.waited = false;
        Poll::Ready(item)
    }
}

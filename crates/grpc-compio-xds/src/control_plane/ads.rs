use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use futures_core::Stream;
use grpc_compio::codec::Streaming;
use grpc_compio::rt;
use grpc_compio::server::{Call, NamedService, RequestSettings, Service};
use grpc_compio::service::CallType;
use grpc_compio::{Code, Request, Response, Status};

use super::{Outbox, Store, serve_stream};
use crate::pb::envoy::service::discovery::v3::aggregated_discovery_service_server::{
    AggregatedDiscoveryService, AggregatedDiscoveryServiceServer,
};
use crate::pb::envoy::service::discovery::v3::{
    DeltaDiscoveryRequest, DeltaDiscoveryResponse, DiscoveryRequest, DiscoveryResponse,
};

/// The response stream of one ADS call.
pub struct AdsResponses {
    outbox: Rc<Outbox>,
    _task: rt::JoinHandle<()>,
}

impl Stream for AdsResponses {
    type Item = Result<DiscoveryResponse, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(r) = self.outbox.items.borrow_mut().pop_front() {
            return Poll::Ready(Some(Ok(r)));
        }
        if self.outbox.done.get() {
            return Poll::Ready(None);
        }
        *self.outbox.waker.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// Never yields: delta xDS is not served.
pub struct NoDelta;

impl Stream for NoDelta {
    type Item = Result<DeltaDiscoveryResponse, Status>;

    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(None)
    }
}

pub(super) struct Ads {
    store: Rc<Store>,
}

impl AggregatedDiscoveryService for Ads {
    type StreamAggregatedResourcesStream = AdsResponses;

    async fn stream_aggregated_resources(
        &self,
        request: Request<Streaming<DiscoveryRequest>>,
    ) -> Result<Response<AdsResponses>, Status> {
        let outbox = Rc::new(Outbox::default());
        let tx = outbox.clone();
        let store = self.store.clone();
        let task = rt::spawn(async move {
            serve_stream(
                request.into_inner(),
                |r| {
                    tx.items.borrow_mut().push_back(r);
                    if let Some(w) = tx.waker.borrow_mut().take() {
                        w.wake();
                    }
                },
                store,
            )
            .await;
            tx.done.set(true);
            if let Some(w) = tx.waker.borrow_mut().take() {
                w.wake();
            }
        });
        Ok(Response::new(AdsResponses {
            outbox,
            _task: task,
        }))
    }

    type DeltaAggregatedResourcesStream = NoDelta;

    async fn delta_aggregated_resources(
        &self,
        _: Request<Streaming<DeltaDiscoveryRequest>>,
    ) -> Result<Response<NoDelta>, Status> {
        Err(Status::new(
            Code::Unimplemented,
            "only state-of-the-world ADS",
        ))
    }
}

/// The ADS service of a control plane serving `store`. Add it to a
/// grpc-compio server.
pub struct AdsServer {
    inner: AggregatedDiscoveryServiceServer<Ads>,
}

impl AdsServer {
    /// Serves `store`.
    pub fn new(store: Rc<Store>) -> Self {
        AdsServer {
            inner: AggregatedDiscoveryServiceServer::new(Ads { store }),
        }
    }
}

impl std::fmt::Debug for AdsServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdsServer").finish_non_exhaustive()
    }
}

impl NamedService for AdsServer {
    const NAME: &'static str = "envoy.service.discovery.v3.AggregatedDiscoveryService";
}

impl Service for AdsServer {
    fn call<'a>(&'a self, call: Call) -> impl Future<Output = Status> + 'a {
        self.inner.call(call)
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        self.inner.call_type(method)
    }

    fn is_idempotent(&self, method: &str) -> bool {
        self.inner.is_idempotent(method)
    }

    fn request_settings(&self) -> RequestSettings {
        self.inner.request_settings()
    }
}

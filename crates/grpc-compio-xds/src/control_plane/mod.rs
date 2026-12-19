//! A small xDS management server, for tests and interop: it serves a
//! [`Store`] of resources over ADS (state of the world), answering each
//! change of subscription and pushing every change of the store to every
//! stream. Resources come from a [`Scenario`] (JSON), or are set directly.
//! An [`LrsServer`] beside it takes the load reports of clusters that send
//! them here.
//!
//! Not a production control plane: no delta xDS, no per-node views, no
//! persistence. Enabled by the `control-plane` feature.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use futures_core::Stream;
use grpc_compio::codec::Streaming;
use grpc_compio::rt;
use grpc_compio::server::{Call, NamedService, Service};
use grpc_compio::service::CallType;
use grpc_compio::{Code, Request, Response, Status};

use crate::pb::envoy::service::discovery::v3::aggregated_discovery_service_server::{
    AggregatedDiscoveryService, AggregatedDiscoveryServiceServer,
};
use crate::pb::envoy::service::discovery::v3::{
    DeltaDiscoveryRequest, DeltaDiscoveryResponse, DiscoveryRequest, DiscoveryResponse,
};
use crate::resource::ResourceType;

mod lrs;
mod scenario;

pub use lrs::{ClusterLoad, LrsServer};
pub use scenario::{Scenario, ScenarioError};

/// The resources a control plane serves, by type and name. Every change
/// bumps the version and is pushed to every stream.
#[derive(Debug, Default)]
pub struct Store {
    resources: RefCell<BTreeMap<ResourceType, BTreeMap<String, prost_types::Any>>>,
    version: Cell<u64>,
    wakers: RefCell<Vec<Waker>>,
}

impl Store {
    /// A store with the resources of `scenario`.
    pub fn from_scenario(scenario: &Scenario) -> Rc<Self> {
        let store = Rc::new(Store::default());
        scenario.apply(&store);
        store
    }

    /// Replaces everything with the resources of `scenario`, as one change.
    pub fn replace(&self, scenario: &Scenario) {
        self.resources.borrow_mut().clear();
        scenario.apply(self);
    }

    pub(crate) fn set(&self, ty: ResourceType, name: &str, any: prost_types::Any) {
        self.resources
            .borrow_mut()
            .entry(ty)
            .or_default()
            .insert(name.to_owned(), any);
        self.changed();
    }

    /// Removes a resource: LDS and CDS clients see it deleted.
    pub fn remove(&self, ty: ResourceType, name: &str) {
        if let Some(m) = self.resources.borrow_mut().get_mut(&ty) {
            m.remove(name);
        }
        self.changed();
    }

    /// The names of the resources of type `ty`.
    pub fn names(&self, ty: ResourceType) -> Vec<String> {
        self.resources
            .borrow()
            .get(&ty)
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default()
    }

    fn changed(&self) {
        self.version.set(self.version.get() + 1);
        for w in self.wakers.borrow_mut().drain(..) {
            w.wake();
        }
    }

    fn response(&self, ty: ResourceType, names: &[String], nonce: u64) -> DiscoveryResponse {
        let all = self.resources.borrow();
        let resources = all
            .get(&ty)
            .map(|m| {
                if names.is_empty() || names.iter().any(|n| n == "*") {
                    // A wildcard subscription: everything of the type.
                    m.values().cloned().collect()
                } else {
                    names.iter().filter_map(|n| m.get(n).cloned()).collect()
                }
            })
            .unwrap_or_default();
        DiscoveryResponse {
            version_info: self.version.get().to_string(),
            resources,
            type_url: ty.type_url().into(),
            nonce: nonce.to_string(),
            ..Default::default()
        }
    }
}

/// Serves one ADS stream from `store`, sending responses through `send`.
pub(crate) async fn serve_stream(
    mut requests: Streaming<DiscoveryRequest>,
    send: impl Fn(DiscoveryResponse),
    store: Rc<Store>,
) {
    let mut subscribed: BTreeMap<ResourceType, Vec<String>> = BTreeMap::new();
    let mut seen_version = store.version.get();
    let mut nonce = 0u64;
    loop {
        enum Ev {
            Request(Box<DiscoveryRequest>),
            Changed,
            Ended,
        }
        let ev = poll_fn(|cx| {
            match Pin::new(&mut requests).poll_next(cx) {
                Poll::Ready(Some(Ok(r))) => return Poll::Ready(Ev::Request(Box::new(r))),
                Poll::Ready(_) => return Poll::Ready(Ev::Ended),
                Poll::Pending => {}
            }
            if store.version.get() != seen_version {
                return Poll::Ready(Ev::Changed);
            }
            store.wakers.borrow_mut().push(cx.waker().clone());
            Poll::Pending
        })
        .await;
        match ev {
            Ev::Ended => return,
            Ev::Request(r) => {
                let Some(ty) = ResourceType::from_type_url(&r.type_url) else {
                    continue;
                };
                let names = r.resource_names.clone();
                // A NACK or ACK of what was sent changes nothing; a new
                // subscription is answered.
                if subscribed.get(&ty) != Some(&names) {
                    subscribed.insert(ty, names.clone());
                    nonce += 1;
                    send(store.response(ty, &names, nonce));
                }
            }
            Ev::Changed => {
                seen_version = store.version.get();
                for (ty, names) in &subscribed {
                    nonce += 1;
                    send(store.response(*ty, names, nonce));
                }
            }
        }
    }
}

/// Responses waiting to go out on one stream.
#[derive(Default)]
struct Outbox {
    items: RefCell<VecDeque<DiscoveryResponse>>,
    waker: RefCell<Option<Waker>>,
    done: Cell<bool>,
}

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

struct Ads {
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
}

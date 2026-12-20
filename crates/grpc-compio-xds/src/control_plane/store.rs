use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::future::poll_fn;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Poll, Waker};

use futures_core::Stream;
use grpc_compio::codec::Streaming;

use super::scenario::Scenario;
use crate::pb::envoy::service::discovery::v3::{DiscoveryRequest, DiscoveryResponse};
use crate::resource::ResourceType;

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
pub(super) struct Outbox {
    pub(super) items: RefCell<VecDeque<DiscoveryResponse>>,
    pub(super) waker: RefCell<Option<Waker>>,
    pub(super) done: Cell<bool>,
}

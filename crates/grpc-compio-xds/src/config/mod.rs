//! A channel's complete xDS configuration, kept up to date.
//!
//! A [`ConfigWatcher`] watches a listener and everything it leads to: its
//! route configuration, the clusters of the virtual host for the channel's
//! authority (through aggregate clusters) and their endpoints. It yields a
//! new [`XdsConfig`] only when every one of those resources has an answer,
//! so a configuration never mixes old and new versions halfway through a
//! change (gRFC A74).

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use grpc_compio::rt;

use crate::client::{ResourceWatch, WatchUpdate, XdsClient};
use crate::resource::{Cluster, ClusterLoadAssignment, Listener, ResourceType, RouteConfiguration};

pub(crate) mod dependencies;

use dependencies::{Answer, Changes, Dependencies, WatchKey};
pub use dependencies::{ClusterChildren, ClusterConfig, XdsConfig};

/// The configuration could not be built: the listener or route
/// configuration is missing or invalid, or no virtual host matches.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("xDS configuration: {0}")]
pub struct ConfigError(pub(crate) String);

/// Watches the xDS configuration of one channel.
pub struct ConfigWatcher {
    latest: Rc<Latest>,
    dynamic: Rc<DynamicShared>,
    _driver: rt::JoinHandle<()>,
}

impl std::fmt::Debug for ConfigWatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConfigWatcher").finish_non_exhaustive()
    }
}

#[derive(Default)]
struct Latest {
    value: RefCell<Option<Result<Rc<XdsConfig>, ConfigError>>>,
    waker: RefCell<Option<Waker>>,
}

impl ConfigWatcher {
    /// Starts watching the listener `listener_name`; virtual hosts are
    /// matched against `authority` (the channel target's host).
    pub fn new(client: &XdsClient, listener_name: &str, authority: &str) -> Self {
        let latest = Rc::new(Latest::default());
        let dynamic = Rc::new(DynamicShared::default());
        let driver = rt::spawn(run(
            client.clone(),
            Dependencies::new(listener_name, authority),
            latest.clone(),
            dynamic.clone(),
        ));
        ConfigWatcher {
            latest,
            dynamic,
            _driver: driver,
        }
    }

    /// The handle that subscribes clusters at call time (for RLS).
    pub fn dynamic_clusters(&self) -> DynamicClusters {
        DynamicClusters {
            shared: self.dynamic.clone(),
        }
    }

    /// The next configuration (or error) since the last call. Updates that
    /// came in between are skipped: only the latest counts.
    pub async fn next(&mut self) -> Result<Rc<XdsConfig>, ConfigError> {
        poll_fn(|cx| self.poll_next(cx)).await
    }

    /// Polls for the next configuration.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Result<Rc<XdsConfig>, ConfigError>> {
        match self.latest.value.borrow_mut().take() {
            Some(v) => Poll::Ready(v),
            None => {
                *self.latest.waker.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

enum AnyWatch {
    Listener(ResourceWatch<Listener>),
    Route(ResourceWatch<RouteConfiguration>),
    Cluster(ResourceWatch<Cluster>),
    Endpoints(ResourceWatch<ClusterLoadAssignment>),
}

enum AnyAnswer {
    Listener(Option<Answer<Listener>>),
    Route(Option<Answer<RouteConfiguration>>),
    Cluster(Option<Answer<Cluster>>),
    Endpoints(Option<Answer<ClusterLoadAssignment>>),
}

/// An answer, or `None` for an error that leaves cached data in place.
fn answer<T: crate::resource::XdsResource>(
    u: WatchUpdate<T>,
    had_data: &mut bool,
) -> Option<Answer<T>> {
    match u {
        WatchUpdate::Resource(r) => {
            *had_data = true;
            Some(Answer::Data(r))
        }
        WatchUpdate::DoesNotExist => {
            *had_data = false;
            Some(Answer::DoesNotExist)
        }
        WatchUpdate::Error(e) if !*had_data => Some(Answer::Error(e.message().to_owned())),
        // An error after good data: keep using the data.
        WatchUpdate::Error(_) => None,
    }
}

impl AnyWatch {
    fn new(client: &XdsClient, key: &WatchKey) -> Self {
        match key.ty {
            ResourceType::Listener => AnyWatch::Listener(client.watch(&key.name)),
            ResourceType::RouteConfiguration => AnyWatch::Route(client.watch(&key.name)),
            ResourceType::Cluster => AnyWatch::Cluster(client.watch(&key.name)),
            ResourceType::ClusterLoadAssignment => AnyWatch::Endpoints(client.watch(&key.name)),
        }
    }

    fn poll(&mut self, cx: &mut Context<'_>, had_data: &mut bool) -> Poll<AnyAnswer> {
        fn ready<T>(p: Poll<Option<T>>) -> Poll<T> {
            match p {
                Poll::Ready(Some(u)) => Poll::Ready(u),
                // A watch ends only with its client.
                _ => Poll::Pending,
            }
        }
        match self {
            AnyWatch::Listener(w) => {
                ready(w.poll_update(cx)).map(|u| AnyAnswer::Listener(answer(u, had_data)))
            }
            AnyWatch::Route(w) => {
                ready(w.poll_update(cx)).map(|u| AnyAnswer::Route(answer(u, had_data)))
            }
            AnyWatch::Cluster(w) => {
                ready(w.poll_update(cx)).map(|u| AnyAnswer::Cluster(answer(u, had_data)))
            }
            AnyWatch::Endpoints(w) => {
                ready(w.poll_update(cx)).map(|u| AnyAnswer::Endpoints(answer(u, had_data)))
            }
        }
    }
}

/// Clusters subscribed at call time, shared by every [`DynamicClusters`]
/// handle of one watcher and read by its driver.
#[derive(Default)]
struct DynamicShared {
    counts: RefCell<BTreeMap<String, usize>>,
    changed: std::cell::Cell<bool>,
    waker: RefCell<Option<Waker>>,
}

impl DynamicShared {
    fn mark_changed(&self) {
        self.changed.set(true);
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }
}

/// Subscribes clusters at call time (gRFC A74), as the RLS policy does for
/// the targets its lookups return. The cluster's CDS and EDS resources are
/// then watched, and the cluster appears in the configuration (and so in the
/// resolver's update) once they have answered.
#[derive(Clone)]
pub struct DynamicClusters {
    shared: Rc<DynamicShared>,
}

impl std::fmt::Debug for DynamicClusters {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicClusters")
            .field("clusters", &*self.shared.counts.borrow())
            .finish()
    }
}

impl DynamicClusters {
    /// Subscribes `cluster` until the returned handle (and every other
    /// handle for it) is dropped.
    pub fn subscribe(&self, cluster: &str) -> ClusterSubscription {
        let mut counts = self.shared.counts.borrow_mut();
        let n = counts.entry(cluster.to_owned()).or_default();
        *n += 1;
        if *n == 1 {
            self.shared.mark_changed();
        }
        ClusterSubscription {
            shared: self.shared.clone(),
            cluster: cluster.to_owned(),
        }
    }
}

/// Keeps a cluster subscribed; dropping it unsubscribes, once no other
/// subscription to the same cluster remains.
pub struct ClusterSubscription {
    shared: Rc<DynamicShared>,
    cluster: String,
}

impl ClusterSubscription {
    /// The cluster.
    pub fn cluster(&self) -> &str {
        &self.cluster
    }
}

impl std::fmt::Debug for ClusterSubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterSubscription")
            .field("cluster", &self.cluster)
            .finish()
    }
}

impl Drop for ClusterSubscription {
    fn drop(&mut self) {
        let mut counts = self.shared.counts.borrow_mut();
        if let Some(n) = counts.get_mut(&self.cluster) {
            *n -= 1;
            if *n == 0 {
                counts.remove(&self.cluster);
                self.shared.mark_changed();
            }
        }
    }
}

enum Woken {
    Answer(WatchKey, AnyAnswer),
    Dynamic,
}

/// The driver: owns the dependency state and the watches.
async fn run(
    client: XdsClient,
    mut deps: Dependencies,
    latest: Rc<Latest>,
    dynamic: Rc<DynamicShared>,
) {
    let mut watches: BTreeMap<WatchKey, (AnyWatch, bool)> = BTreeMap::new();
    let mut changes = deps.start();
    loop {
        for k in changes.unwatch.drain(..) {
            watches.remove(&k);
        }
        for k in changes.watch.drain(..) {
            let w = AnyWatch::new(&client, &k);
            watches.insert(k, (w, false));
        }
        if let Some(config) = changes.config.take() {
            *latest.value.borrow_mut() = Some(config.map_err(ConfigError));
            if let Some(w) = latest.waker.borrow_mut().take() {
                w.wake();
            }
        }

        // The next answer from any watch, or a change of subscriptions.
        let woken = poll_fn(|cx| {
            if dynamic.changed.replace(false) {
                return Poll::Ready(Woken::Dynamic);
            }
            *dynamic.waker.borrow_mut() = Some(cx.waker().clone());
            for (key, (w, had_data)) in watches.iter_mut() {
                if let Poll::Ready(a) = w.poll(cx, had_data) {
                    return Poll::Ready(Woken::Answer(key.clone(), a));
                }
            }
            Poll::Pending
        })
        .await;
        changes = match woken {
            Woken::Dynamic => {
                let names = dynamic.counts.borrow().keys().cloned().collect();
                deps.set_dynamic(names)
            }
            Woken::Answer(key, a) => match a {
                AnyAnswer::Listener(Some(a)) => deps.on_listener(&key.name, a),
                AnyAnswer::Route(Some(a)) => deps.on_route(&key.name, a),
                AnyAnswer::Cluster(Some(a)) => deps.on_cluster(&key.name, a),
                AnyAnswer::Endpoints(Some(a)) => deps.on_endpoints(&key.name, a),
                _ => Changes::default(),
            },
        };
    }
}

#[cfg(test)]
mod tests;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use grpc_compio::rt;

use super::dependencies::XdsConfig;
use super::dependencies::{Answer, Changes, Dependencies, WatchKey};
use super::{DynamicClusters, DynamicShared};
use crate::client::{ResourceWatch, WatchUpdate, XdsClient};
use crate::resource::{Cluster, ClusterLoadAssignment, Listener, ResourceType, RouteConfiguration};

/// The configuration could not be built: the listener or route
/// configuration is missing or invalid, or no virtual host matches.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("xDS configuration: {0}")]
#[must_use]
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
pub(super) fn answer<T: crate::resource::XdsResource>(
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

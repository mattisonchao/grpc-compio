use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::task::Waker;

/// Clusters subscribed at call time, shared by every [`DynamicClusters`]
/// handle of one watcher and read by its driver.
#[derive(Default)]
pub(super) struct DynamicShared {
    pub(super) counts: RefCell<BTreeMap<String, usize>>,
    pub(super) changed: std::cell::Cell<bool>,
    pub(super) waker: RefCell<Option<Waker>>,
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
    pub(super) shared: Rc<DynamicShared>,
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
    #[cfg_attr(not(test), allow(dead_code))]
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
        } // coverage: unreachable (a live subscription always holds a count)
    }
}

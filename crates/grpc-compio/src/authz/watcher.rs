//! A policy read from a file and read again while the server runs (gRFC
//! A43's file watcher), and the per-slot view of a server's policies.

use std::cell::RefCell;
use std::fmt;
use std::path::{Path, PathBuf};
use std::rc::Rc;
// The file's policy is shared by every slot that serves with it.
#[allow(clippy::disallowed_types)]
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use super::policy::PolicyError;
use super::rbac::AuthorizationPolicy;
use crate::rt;

/// An authorization policy in a JSON file (gRFC A43), read again every
/// refresh interval: gRPC's file watcher policy provider.
///
/// The file is read and parsed when the watcher is built; a file that
/// can't be read or doesn't parse fails [`new`](Self::new). After that,
/// while a server serves with the watcher (see
/// [`Server::authorization_policy_watcher`](crate::server::Server::authorization_policy_watcher)),
/// the file is read again every `refresh_interval`. When its contents
/// changed and parse, the new policy decides every call that starts from
/// then on, on every slot; calls already running aren't checked again.
/// When the new contents don't parse (or the file can't be read), the
/// last good policy stays in use and a warning is logged.
///
/// One watcher serves every slot: clone it (a cheap handle) into each
/// slot's server. One slot reads the file, on a task of its runtime (if
/// that runtime stops, the next slot to check a call takes over); the
/// others see the new policy without taking a lock. The task stops once
/// every handle (the application's and the servers') is dropped.
/// [`reload`](Self::reload) reads the file at once, for a signal handler
/// or a test.
///
/// ```no_run
/// use std::time::Duration;
/// use grpc_compio::authz::PolicyFileWatcher;
/// use grpc_compio::server::Server;
///
/// # fn f() -> Result<(), grpc_compio::authz::PolicyError> {
/// let watcher = PolicyFileWatcher::new("/etc/grpc/authz.json", Duration::from_secs(60))?;
/// let server = Server::builder().authorization_policy_watcher(watcher.clone());
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct PolicyFileWatcher {
    shared: Arc<Shared>,
}

/// What every handle and every slot share.
struct Shared {
    path: PathBuf,
    interval: Duration,
    /// Bumped each time `state` takes a new policy, so slots notice without
    /// locking.
    version: AtomicU64,
    /// Whether some slot runs the refresh task.
    refreshing: AtomicBool,
    // Locked only to reload and when a slot sees a new version.
    #[allow(clippy::disallowed_types)]
    state: Mutex<State>,
}

struct State {
    /// The file's contents, as last read.
    contents: String,
    /// The policy from the last contents that parsed.
    policy: Arc<AuthorizationPolicy>,
}

impl fmt::Debug for PolicyFileWatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PolicyFileWatcher")
            .field("path", &self.shared.path)
            .field("refresh_interval", &self.shared.interval)
            .finish_non_exhaustive()
    }
}

impl PolicyFileWatcher {
    /// Reads and parses the policy in the file at `path`, to read again
    /// every `refresh_interval`.
    ///
    /// # Errors
    ///
    /// [`PolicyError`] when `refresh_interval` is zero, the file can't be
    /// read, or its policy doesn't parse (see
    /// [`AuthorizationPolicy::from_json`]).
    // The one lock, shared by the slots: see `Shared::state`.
    #[allow(clippy::disallowed_types)]
    pub fn new(path: impl AsRef<Path>, refresh_interval: Duration) -> Result<Self, PolicyError> {
        if refresh_interval.is_zero() {
            return Err(PolicyError::Invalid(
                "the refresh interval of a policy file watcher must be more than zero".into(),
            ));
        }
        let path = path.as_ref().to_owned();
        let contents = read(&path)?;
        let policy = AuthorizationPolicy::from_json(&contents)?;
        Ok(PolicyFileWatcher {
            shared: Arc::new(Shared {
                path,
                interval: refresh_interval,
                version: AtomicU64::new(0),
                refreshing: AtomicBool::new(false),
                state: Mutex::new(State {
                    contents,
                    policy: Arc::new(policy),
                }),
            }),
        })
    }

    /// The file the policy is read from.
    pub fn path(&self) -> &Path {
        &self.shared.path
    }

    /// How often the file is read again.
    pub fn refresh_interval(&self) -> Duration {
        self.shared.interval
    }

    /// The policy in use: the last one that parsed.
    pub fn policy(&self) -> Arc<AuthorizationPolicy> {
        self.shared.lock().policy.clone()
    }

    /// Reads the file now. `Ok(true)` when its contents changed and the new
    /// policy is now in use, `Ok(false)` when they hadn't changed.
    ///
    /// # Errors
    ///
    /// [`PolicyError`] when the file can't be read or its policy doesn't
    /// parse; the policy in use stays.
    pub fn reload(&self) -> Result<bool, PolicyError> {
        self.shared.reload()
    }

    /// Starts reading the file every refresh interval on the current slot,
    /// unless another slot already does. `true` when this slot started it.
    pub(crate) fn start_refreshing(&self) -> bool {
        if self.shared.refreshing.swap(true, Ordering::AcqRel) {
            return false;
        }
        rt::spawn(refresh(Arc::downgrade(&self.shared))).detach();
        true
    }

    /// Takes over reading the file when no slot does any more (the slot
    /// that did stopped its runtime), reading it at once since that task
    /// may have missed a change.
    fn take_over_if_stopped(&self) {
        if self.shared.refreshing.load(Ordering::Acquire) || !self.start_refreshing() {
            return;
        }
        self.shared.reload_and_log();
    }
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn reload(&self) -> Result<bool, PolicyError> {
        let contents = read(&self.path)?;
        let mut state = self.lock();
        if contents == state.contents {
            return Ok(false);
        }
        let policy = AuthorizationPolicy::from_json(&contents)?;
        state.contents = contents;
        state.policy = Arc::new(policy);
        self.version.fetch_add(1, Ordering::Release);
        Ok(true)
    }

    /// [`reload`](Self::reload), logging what happened.
    fn reload_and_log(&self) {
        match self.reload() {
            // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
            Ok(true) => tracing::info!(
                path = %self.path.display(),
                "authorization policy reloaded"
            ),
            Ok(false) => {}
            Err(error) => tracing::warn!(
                path = %self.path.display(),
                %error,
                "authorization policy not reloaded; keeping the last good one"
            ),
        }
    }
}

fn read(path: &Path) -> Result<String, PolicyError> {
    // Host configuration: on the real disk, outside compio-sim.
    crate::rt::on_the_real_disk(|| std::fs::read_to_string(path))
        .map_err(|e| PolicyError::Invalid(format!("can't read {}: {e}", path.display())))
}

/// Clears `refreshing` when the refresh task ends (or its slot's runtime
/// drops it), so another slot can take over.
struct Refreshing(Weak<Shared>);

impl Drop for Refreshing {
    fn drop(&mut self) {
        if let Some(shared) = self.0.upgrade() {
            shared.refreshing.store(false, Ordering::Release);
        }
    }
}

/// Reads the file every interval until every handle to it is gone. The
/// task clears `refreshing` when it ends, even if it never ran.
fn refresh(shared: Weak<Shared>) -> impl std::future::Future<Output = ()> {
    let refreshing = Refreshing(shared.clone());
    async move {
        let _refreshing = refreshing;
        refresh_every_interval(shared).await;
    }
}

async fn refresh_every_interval(shared: Weak<Shared>) {
    let Some(interval) = shared.upgrade().map(|s| s.interval) else {
        return;
    };
    loop {
        rt::sleep(interval).await;
        let Some(shared) = shared.upgrade() else {
            return;
        };
        shared.reload_and_log();
    }
}

/// A server's policies, as one slot sees them: static ones, and watched
/// ones with this slot's copy of their current policy.
#[derive(Debug, Clone, Default)]
pub(crate) struct Policies {
    sources: Vec<Source>,
}

#[derive(Debug, Clone)]
enum Source {
    Fixed(Arc<AuthorizationPolicy>),
    Watched(Watched),
}

/// A watcher, with the version of its policy this slot last copied.
#[derive(Debug, Clone)]
struct Watched {
    watcher: PolicyFileWatcher,
    cached: RefCell<(u64, Rc<AuthorizationPolicy>)>,
}

impl Policies {
    pub(crate) fn push(&mut self, policy: AuthorizationPolicy) {
        self.sources.push(Source::Fixed(Arc::new(policy)));
    }

    pub(crate) fn push_watcher(&mut self, watcher: PolicyFileWatcher) {
        let (version, policy) = snapshot(&watcher.shared);
        self.sources.push(Source::Watched(Watched {
            watcher,
            cached: RefCell::new((version, Rc::new(policy))),
        }));
    }

    /// Starts the refresh tasks of the watched policies (one slot per
    /// watcher runs it).
    pub(crate) fn serve(&self) {
        for source in &self.sources {
            if let Source::Watched(watched) = source {
                let _ = watched.watcher.start_refreshing();
            }
        }
    }

    /// Checks the call whose head is `head` against every policy, in the
    /// order they were added: each must allow it.
    pub(crate) fn check(&self, head: &http::request::Parts) -> Result<(), crate::Status> {
        if self.sources.is_empty() {
            return Ok(());
        }
        // This slot's copies, refreshed when a watcher took a new policy:
        // an atomic load per watcher on the common path.
        let watched: Vec<Rc<AuthorizationPolicy>> = self
            .sources
            .iter()
            .filter_map(|source| match source {
                Source::Fixed(_) => None,
                Source::Watched(watched) => Some(watched.current()),
            })
            .collect();
        let mut watched = watched.iter();
        let policies: Vec<&AuthorizationPolicy> = self
            .sources
            .iter()
            .map(|source| match source {
                Source::Fixed(policy) => &**policy,
                Source::Watched(_) => &**watched.next().expect("one copy per watched policy"),
            })
            .collect();
        super::check_all(&policies, head)
    }
}

impl Watched {
    /// This slot's copy of the watcher's policy, copied again when the
    /// watcher has a newer one.
    fn current(&self) -> Rc<AuthorizationPolicy> {
        self.watcher.take_over_if_stopped();
        let shared = &self.watcher.shared;
        let mut cached = self.cached.borrow_mut();
        if shared.version.load(Ordering::Acquire) != cached.0 {
            let (version, policy) = snapshot(shared);
            *cached = (version, Rc::new(policy));
        }
        cached.1.clone()
    }
}

/// The watcher's version and a copy of its policy, read together. The
/// copy is this slot's own, so checking a call touches no memory another
/// slot writes.
fn snapshot(shared: &Shared) -> (u64, AuthorizationPolicy) {
    let state = shared.lock();
    (
        shared.version.load(Ordering::Acquire),
        AuthorizationPolicy::clone(&state.policy),
    )
}

#[cfg(test)]
mod tests;

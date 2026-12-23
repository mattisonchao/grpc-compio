//! Helpers for grpc-compio's own unit tests.

use std::sync::OnceLock;

/// Keeps a second, never-dropped dispatcher alive. Every test that captures
/// `tracing` events with a thread's default subscriber calls it first.
///
/// tracing-core caches each callsite's interest. While only one dispatcher
/// is alive it takes a lock-free path that asks the registering thread's
/// own default, so a test without a capture can cache `never` for a
/// callsite another test's capture is using, and that capture then sees
/// nothing (#182; the race bb247189 fixed in grpc-compio-logging's tests).
/// With a second dispatcher alive, every rebuild takes the path that asks
/// all live dispatchers, and registering it rebuilds the cache.
pub(crate) fn keep_a_second_dispatcher() {
    static KEEP: OnceLock<tracing::Dispatch> = OnceLock::new();
    KEEP.get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
}

/// A waker that records the thread that woke it: a task woken from another
/// slot through the wake gate is woken from its own thread.
// Used by the server's tests only, so far.
#[cfg_attr(not(feature = "server"), allow(dead_code))]
#[derive(Default)]
pub(crate) struct WokenOn(std::sync::Mutex<Option<std::thread::ThreadId>>);

impl std::task::Wake for WokenOn {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        *self.0.lock().expect("not poisoned") = Some(std::thread::current().id());
    }
}

#[cfg_attr(not(feature = "server"), allow(dead_code))]
impl WokenOn {
    /// A new one, and the waker that records into it.
    pub(crate) fn waker() -> (std::sync::Arc<Self>, std::task::Waker) {
        let woken_on = std::sync::Arc::new(WokenOn::default());
        let waker = std::task::Waker::from(woken_on.clone());
        (woken_on, waker)
    }

    /// The thread that woke it, waiting up to 10 s for the wake (the wake
    /// gate's drainer runs as the runtime turns).
    pub(crate) async fn thread(&self) -> Option<std::thread::ThreadId> {
        for _ in 0..10_000 {
            if let Some(thread) = *self.0.lock().expect("not poisoned") {
                return Some(thread);
            }
            crate::rt::sleep(std::time::Duration::from_millis(1)).await;
        }
        None
    }
}

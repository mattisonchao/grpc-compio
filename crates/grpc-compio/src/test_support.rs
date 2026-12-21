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

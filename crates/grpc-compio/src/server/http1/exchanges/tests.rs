use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Wake;

use super::*;

/// Counts its wakes.
#[derive(Default)]
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// With nothing to read past, the connection task waits to be told; a
/// flight's end tells it too.
#[test]
fn the_connection_waits_for_something_to_do() {
    rt::test(|| async {
        let exchanges = Exchanges::default();
        let count = Arc::new(Count::default());
        let waker = Waker::from(count.clone());
        exchanges.poll_read_past(&mut Context::from_waker(&waker), 10, Duration::from_secs(1));
        assert_eq!(count.0.load(Ordering::Relaxed), 0);
        let flight = exchanges.start();
        drop(flight);
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
        assert!(!exchanges.closing());
        exchanges.close();
        assert!(exchanges.closing());
    });
}

use std::time::Duration;

use hyper::rt::Timer;

use super::*;

#[test]
fn a_sleep_fires_at_its_deadline() {
    rt::test(|| async {
        let timer = RtTimer;
        let start = timer.now();
        timer.sleep(Duration::from_millis(20)).await;
        assert!(rt::now() >= start + Duration::from_millis(20));
        // A deadline already past fires at once.
        timer.sleep_until(start).await;
    });
}

#[test]
fn a_reset_sleep_waits_for_its_new_deadline() {
    rt::test(|| async {
        let timer = RtTimer;
        let start = rt::now();
        // Reset before it fires: later.
        let mut sleep = timer.sleep(Duration::from_millis(10));
        timer.reset(&mut sleep, start + Duration::from_millis(40));
        sleep.as_mut().await;
        assert!(rt::now() >= start + Duration::from_millis(40));
        // Reset after it fired: it waits again.
        let again = rt::now() + Duration::from_millis(20);
        timer.reset(&mut sleep, again);
        sleep.as_mut().await;
        assert!(rt::now() >= again);
        // Reset while its timer runs, earlier: the task re-arms.
        let mut sleep = timer.sleep(Duration::from_secs(60));
        rt::yield_now().await;
        timer.reset(&mut sleep, rt::now() + Duration::from_millis(10));
        rt::timeout(Duration::from_secs(10), sleep)
            .await
            .expect("the earlier deadline");
    });
}

#[test]
fn a_dropped_sleep_ends_its_task() {
    rt::test(|| async {
        let sleep = RtSleep::new(rt::now() + Duration::from_secs(60));
        let handle = sleep.0.clone();
        rt::yield_now().await;
        assert!(handle.lock().task.is_some());
        drop(sleep);
        rt::yield_now().await;
        // Only this handle is left: the task let go of its own.
        assert_eq!(Arc::strong_count(&handle.0), 1);
    });
}

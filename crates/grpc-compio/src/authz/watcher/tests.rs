use super::*;

/// Short, as the refresh tests sleep it for real on compio; reads fall
/// half an interval away from the checks.
const INTERVAL: Duration = Duration::from_millis(400);

/// A policy named `name` that allows everything.
fn policy(name: &str) -> String {
    format!(r#"{{"name": "{name}", "allow_rules": [{{"name": "all"}}]}}"#)
}

/// A file of its own for each test, holding `contents`.
fn file(test: &str, contents: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "grpc-compio-authz-{}-{test}.json",
        std::process::id()
    ));
    std::fs::write(&path, contents).unwrap();
    path
}

#[test]
fn reads_the_file_when_built() {
    let path = file("built", &policy("v1"));
    let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
    assert_eq!(watcher.policy().name(), "v1");
    assert_eq!(watcher.path(), path);
    assert_eq!(watcher.refresh_interval(), INTERVAL);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn an_invalid_first_file_fails() {
    let path = file("invalid-first", r#"{"name": "v1"}"#);
    let err = PolicyFileWatcher::new(&path, INTERVAL).unwrap_err();
    assert!(err.to_string().contains("allow_rules"), "{err}");
    std::fs::remove_file(&path).unwrap();

    let err = PolicyFileWatcher::new(&path, INTERVAL).unwrap_err();
    assert!(err.to_string().contains("can't read"), "{err}");
}

#[test]
fn a_zero_interval_fails() {
    let path = file("zero", &policy("v1"));
    let err = PolicyFileWatcher::new(&path, Duration::ZERO).unwrap_err();
    assert!(err.to_string().contains("refresh interval"), "{err}");
    std::fs::remove_file(path).unwrap();
}

#[test]
fn reload_takes_new_contents_and_keeps_the_last_good_policy() {
    let path = file("reload", &policy("v1"));
    let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
    assert!(!watcher.reload().unwrap(), "the contents didn't change");
    assert_eq!(watcher.shared.version.load(Ordering::Acquire), 0);

    std::fs::write(&path, policy("v2")).unwrap();
    assert!(watcher.reload().unwrap());
    assert_eq!(watcher.policy().name(), "v2");
    assert_eq!(watcher.shared.version.load(Ordering::Acquire), 1);

    std::fs::write(&path, "{ not json").unwrap();
    assert!(watcher.reload().is_err());
    assert_eq!(watcher.policy().name(), "v2");
    assert_eq!(watcher.shared.version.load(Ordering::Acquire), 1);

    // A file that went away keeps the policy too.
    std::fs::remove_file(&path).unwrap();
    assert!(watcher.reload().is_err());
    assert_eq!(watcher.policy().name(), "v2");

    // Good contents after bad ones take effect.
    std::fs::write(&path, policy("v3")).unwrap();
    assert!(watcher.reload().unwrap());
    assert_eq!(watcher.policy().name(), "v3");
    std::fs::remove_file(path).unwrap();
}

/// A core copies the policy again only when the version moved.
#[test]
fn a_core_copies_a_new_policy_once() {
    rt::test(|| async {
        let path = file("copies", &policy("v1"));
        let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
        let mut policies = Policies::default();
        policies.push_watcher(watcher.clone());
        let Source::Watched(watched) = &policies.sources[0] else {
            panic!("a watched policy");
        };
        let first = watched.current();
        assert!(Rc::ptr_eq(&first, &watched.current()), "copied again");
        assert_eq!(first.name(), "v1");

        std::fs::write(&path, policy("v2")).unwrap();
        watcher.reload().unwrap();
        let second = watched.current();
        assert_eq!(second.name(), "v2");
        assert!(Rc::ptr_eq(&second, &watched.current()), "copied again");
        std::fs::remove_file(path).unwrap();
    });
}

#[test]
fn the_refresh_task_reads_the_file_every_interval() {
    rt::test(|| async {
        let path = file("refresh", &policy("v1"));
        let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
        let task = rt::spawn(refresh(Arc::downgrade(&watcher.shared)));

        std::fs::write(&path, policy("v2")).unwrap();
        rt::sleep(INTERVAL / 2).await;
        assert_eq!(watcher.policy().name(), "v1", "read before the interval");
        rt::sleep(INTERVAL).await;
        assert_eq!(watcher.policy().name(), "v2");

        // Bad contents are skipped, and the task goes on.
        std::fs::write(&path, "[]").unwrap();
        rt::sleep(INTERVAL).await;
        assert_eq!(watcher.policy().name(), "v2");
        std::fs::write(&path, policy("v3")).unwrap();
        rt::sleep(INTERVAL).await;
        assert_eq!(watcher.policy().name(), "v3");

        // Dropping the last handle stops the task at its next wakeup.
        drop(watcher);
        rt::timeout(INTERVAL * 2, task)
            .await
            .expect("the refresh task stopped")
            .unwrap();
        std::fs::remove_file(path).unwrap();
    });
}

#[test]
fn one_refresh_task_per_watcher() {
    rt::test(|| async {
        let path = file("one-task", &policy("v1"));
        let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
        watcher.start_refreshing();
        assert!(watcher.shared.refreshing.load(Ordering::Acquire));
        // A second core (or server) finds it running, and starts none.
        watcher.clone().start_refreshing();
        assert!(watcher.shared.refreshing.load(Ordering::Acquire));

        // The task holds no handle: dropping the last one ends it, and
        // with it the claim.
        let shared = Arc::downgrade(&watcher.shared);
        drop(watcher);
        assert!(
            shared.upgrade().is_none(),
            "the task kept the watcher alive"
        );
        std::fs::remove_file(path).unwrap();
    });
}

#[test]
fn a_stopped_refresh_task_lets_another_core_take_over() {
    rt::test(|| async {
        let path = file("take-over", &policy("v1"));
        let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
        assert!(!watcher.shared.refreshing.swap(true, Ordering::AcqRel));
        // As if the core running the task stopped its runtime.
        drop(rt::spawn(refresh(Arc::downgrade(&watcher.shared))));
        rt::yield_now().await;
        assert!(!watcher.shared.refreshing.load(Ordering::Acquire));
        std::fs::remove_file(path).unwrap();
    });
}

#[test]
fn a_core_checking_a_call_takes_over_from_a_stopped_task() {
    rt::test(|| async {
        let path = file("take-over-reads", &policy("v1"));
        let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
        let mut policies = Policies::default();
        policies.push_watcher(watcher.clone());
        // The core that ran the task stopped its runtime, dropping it.
        assert!(!watcher.shared.refreshing.swap(true, Ordering::AcqRel));
        drop(rt::spawn(refresh(Arc::downgrade(&watcher.shared))));
        rt::yield_now().await;
        assert!(!watcher.shared.refreshing.load(Ordering::Acquire));

        // Another core checks a call: it reads the file at once, as the
        // stopped task may have missed a change, then every interval.
        std::fs::write(&path, policy("v2")).unwrap();
        let Source::Watched(watched) = &policies.sources[0] else {
            unreachable!("one watched policy")
        };
        assert_eq!(watched.current().name(), "v2");
        assert!(watcher.shared.refreshing.load(Ordering::Acquire));
        std::fs::write(&path, policy("v3")).unwrap();
        rt::sleep(INTERVAL * 3 / 2).await;
        assert_eq!(watcher.policy().name(), "v3");
        drop(policies);
        drop(watcher);
        std::fs::remove_file(path).unwrap();
    });
}

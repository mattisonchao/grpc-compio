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
    write(&path, contents);
    path
}

/// Writes `contents` to `path` on the real disk, where the watcher reads
/// it (outside compio-sim's simulation).
fn write(path: &Path, contents: impl AsRef<[u8]>) {
    crate::rt::on_the_real_disk(|| std::fs::write(path, contents)).unwrap();
}

/// Removes `path` from the real disk.
fn remove(path: &Path) {
    crate::rt::on_the_real_disk(|| std::fs::remove_file(path)).unwrap();
}

#[test]
fn reads_the_file_when_built() {
    let path = file("built", &policy("v1"));
    let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
    assert_eq!(watcher.policy().name(), "v1");
    assert_eq!(watcher.path(), path);
    assert_eq!(watcher.refresh_interval(), INTERVAL);
    remove(&path);
}

#[test]
fn an_invalid_first_file_fails() {
    let path = file("invalid-first", r#"{"name": "v1"}"#);
    let err = PolicyFileWatcher::new(&path, INTERVAL).unwrap_err();
    assert!(err.to_string().contains("allow_rules"), "{err}");
    remove(&path);

    let err = PolicyFileWatcher::new(&path, INTERVAL).unwrap_err();
    assert!(err.to_string().contains("can't read"), "{err}");
}

#[test]
fn a_zero_interval_fails() {
    let path = file("zero", &policy("v1"));
    let err = PolicyFileWatcher::new(&path, Duration::ZERO).unwrap_err();
    assert!(err.to_string().contains("refresh interval"), "{err}");
    remove(&path);
}

#[test]
fn reload_takes_new_contents_and_keeps_the_last_good_policy() {
    let path = file("reload", &policy("v1"));
    let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
    assert!(!watcher.reload().unwrap(), "the contents didn't change");
    assert_eq!(watcher.shared.version.load(Ordering::Acquire), 0);

    write(&path, policy("v2"));
    assert!(watcher.reload().unwrap());
    assert_eq!(watcher.policy().name(), "v2");
    assert_eq!(watcher.shared.version.load(Ordering::Acquire), 1);

    write(&path, "{ not json");
    assert!(watcher.reload().is_err());
    assert_eq!(watcher.policy().name(), "v2");
    assert_eq!(watcher.shared.version.load(Ordering::Acquire), 1);

    // A file that went away keeps the policy too.
    remove(&path);
    assert!(watcher.reload().is_err());
    assert_eq!(watcher.policy().name(), "v2");

    // Good contents after bad ones take effect.
    write(&path, policy("v3"));
    assert!(watcher.reload().unwrap());
    assert_eq!(watcher.policy().name(), "v3");
    remove(&path);
}

/// A slot copies the policy again only when the version moved.
#[test]
fn a_slot_copies_a_new_policy_once() {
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

        write(&path, policy("v2"));
        watcher.reload().unwrap();
        let second = watched.current();
        assert_eq!(second.name(), "v2");
        assert!(Rc::ptr_eq(&second, &watched.current()), "copied again");
        remove(&path);
    });
}

#[test]
fn the_refresh_task_reads_the_file_every_interval() {
    rt::test(|| async {
        let path = file("refresh", &policy("v1"));
        let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
        let task = rt::spawn(refresh(Arc::downgrade(&watcher.shared)));

        write(&path, policy("v2"));
        rt::sleep(INTERVAL / 2).await;
        assert_eq!(watcher.policy().name(), "v1", "read before the interval");
        rt::sleep(INTERVAL).await;
        assert_eq!(watcher.policy().name(), "v2");

        // Bad contents are skipped, and the task goes on.
        write(&path, "[]");
        rt::sleep(INTERVAL).await;
        assert_eq!(watcher.policy().name(), "v2");
        write(&path, policy("v3"));
        rt::sleep(INTERVAL).await;
        assert_eq!(watcher.policy().name(), "v3");

        // Dropping the last handle stops the task at its next wakeup.
        drop(watcher);
        rt::timeout(INTERVAL * 2, task)
            .await
            .expect("the refresh task stopped")
            .unwrap();
        remove(&path);
    });
}

#[test]
fn one_refresh_task_per_watcher() {
    rt::test(|| async {
        let path = file("one-task", &policy("v1"));
        let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
        watcher.start_refreshing();
        assert!(watcher.shared.refreshing.load(Ordering::Acquire));
        // A second slot (or server) finds it running, and starts none.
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
        remove(&path);
    });
}

#[test]
fn a_stopped_refresh_task_lets_another_slot_take_over() {
    rt::test(|| async {
        let path = file("take-over", &policy("v1"));
        let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
        assert!(!watcher.shared.refreshing.swap(true, Ordering::AcqRel));
        // As if the slot running the task stopped its runtime.
        drop(rt::spawn(refresh(Arc::downgrade(&watcher.shared))));
        // compio drops the cancelled task's future before this task runs again;
        // compio-sim may run this task first, so wait a bounded few turns.
        for _ in 0..100 {
            if !watcher.shared.refreshing.load(Ordering::Acquire) {
                break;
            }
            rt::yield_now().await;
        }
        assert!(!watcher.shared.refreshing.load(Ordering::Acquire));
        remove(&path);
    });
}

#[test]
fn a_slot_checking_a_call_takes_over_from_a_stopped_task() {
    rt::test(|| async {
        let path = file("take-over-reads", &policy("v1"));
        let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
        let mut policies = Policies::default();
        policies.push_watcher(watcher.clone());
        // The slot that ran the task stopped its runtime, dropping it.
        assert!(!watcher.shared.refreshing.swap(true, Ordering::AcqRel));
        drop(rt::spawn(refresh(Arc::downgrade(&watcher.shared))));
        // compio drops the cancelled task's future before this task runs again;
        // compio-sim may run this task first, so wait a bounded few turns.
        for _ in 0..100 {
            if !watcher.shared.refreshing.load(Ordering::Acquire) {
                break;
            }
            rt::yield_now().await;
        }
        assert!(!watcher.shared.refreshing.load(Ordering::Acquire));

        // Another slot checks a call: it reads the file at once, as the
        // stopped task may have missed a change, then every interval.
        write(&path, policy("v2"));
        let Source::Watched(watched) = &policies.sources[0] else {
            unreachable!("one watched policy")
        };
        assert_eq!(watched.current().name(), "v2");
        assert!(watcher.shared.refreshing.load(Ordering::Acquire));
        write(&path, policy("v3"));
        rt::sleep(INTERVAL * 3 / 2).await;
        assert_eq!(watcher.policy().name(), "v3");
        drop(policies);
        drop(watcher);
        remove(&path);
    });
}

/// `Debug` names the file and the refresh interval.
#[test]
fn debug_names_the_file_and_interval() {
    let path = file("debug", &policy("v1"));
    let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
    let debug = format!("{watcher:?}");
    assert!(debug.contains("PolicyFileWatcher"), "{debug}");
    assert!(debug.contains("refresh_interval: 400ms"), "{debug}");
    remove(&path);
}

/// A logged reload takes a new policy and keeps the last good one when the
/// file breaks, with the log enabled.
#[test]
fn logged_reloads_take_good_policies_and_keep_the_last_one() {
    let path = file("logged", &policy("v1"));
    let watcher = PolicyFileWatcher::new(&path, INTERVAL).unwrap();
    crate::test_support::keep_a_second_dispatcher();
    tracing::subscriber::with_default(crate::authz::check_tests::Everything, || {
        write(&path, policy("v2"));
        watcher.shared.reload_and_log();
        assert_eq!(watcher.policy().name(), "v2");
        write(&path, "{ not json");
        watcher.shared.reload_and_log();
        assert_eq!(watcher.policy().name(), "v2");
    });
    remove(&path);
}

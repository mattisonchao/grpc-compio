use super::*;

#[test]
fn interval_round_trips_and_rejects_other_lines() {
    let i = Interval {
        t: 30,
        calls: 1200,
        errors: 1,
        p50_us: 400,
        p99_us: 2100,
        max_us: 9000,
    };
    assert_eq!(Interval::parse(&i.to_string()), Some(i));
    assert_eq!(Interval::parse("OK soak"), None);
    assert_eq!(Interval::parse("SOAK t=1 calls=x"), None);
    assert_eq!(Interval::parse("SOAK t=1 calls=2"), None);
    assert_eq!(Interval::parse("SOAK t"), None);
}

#[test]
fn percentiles_by_nearest_rank() {
    assert_eq!(percentile(&[], 0.5), 0);
    let v: Vec<u64> = (1..=100).collect();
    assert_eq!(percentile(&v, 0.5), 50);
    assert_eq!(percentile(&v, 0.99), 99);
    assert_eq!(percentile(&v, 0.0), 1);
    assert_eq!(percentile(&v, 1.0), 100);
    let mut l = vec![5, 1, 3];
    let i = Interval::from_latencies(10, &mut l, 3, 0);
    assert_eq!((i.p50_us, i.p99_us, i.max_us), (3, 5, 5));
    assert_eq!(Interval::from_latencies(10, &mut [], 0, 0).max_us, 0);
}

fn flat(n: u64, rss: impl Fn(u64) -> u64, fds: impl Fn(u64) -> u64) -> Vec<Usage> {
    (1..=n)
        .map(|k| Usage {
            t: k * 10,
            rss_kib: rss(k),
            fds: fds(k),
        })
        .collect()
}

#[test]
fn steady_usage_passes() {
    let s = flat(100, |k| 50_000 + (k % 3) * 500, |k| 20 + k % 2);
    let [rss, fds] = check_usage("server", &s, 1000, 10).expect("enough samples");
    assert!(!rss.failed && !fds.failed, "{rss:?} {fds:?}");
}

#[test]
fn warm_up_growth_is_ignored() {
    // Grows fast for the first 10 % of the run, then stays flat.
    let s = flat(100, |k| if k <= 10 { k * 20_000 } else { 200_000 }, |_| 20);
    let [rss, _] = check_usage("server", &s, 1000, 10).expect("enough samples");
    assert!(!rss.failed, "{rss:?}");
}

#[test]
fn a_leak_fails_and_small_growth_does_not() {
    // 1 MiB a sample: about 80 MiB over the checked part, past 25 %.
    let s = flat(100, |k| 50_000 + k * 1024, |_| 20);
    let [rss, _] = check_usage("server", &s, 1000, 10).expect("enough samples");
    assert!(rss.failed, "{rss:?}");
    // 50 % growth of a small process, but under the 32 MiB floor.
    let s = flat(100, |k| if k > 80 { 30_000 } else { 20_000 }, |_| 20);
    let [rss, _] = check_usage("client", &s, 1000, 10).expect("enough samples");
    assert!(!rss.failed, "{rss:?}");
    // Past the floor but under 25 % of a large process.
    let s = flat(100, |k| if k > 80 { 440_000 } else { 400_000 }, |_| 20);
    let [rss, _] = check_usage("server", &s, 1000, 10).expect("enough samples");
    assert!(!rss.failed, "{rss:?}");
}

#[test]
fn leaked_descriptors_fail() {
    let s = flat(100, |_| 50_000, |k| 20 + k / 5);
    let [_, fds] = check_usage("server", &s, 1000, 10).expect("enough samples");
    assert!(fds.failed, "{fds:?}");
    let s = flat(100, |_| 50_000, |k| if k == 95 { 28 } else { 20 });
    let [_, fds] = check_usage("server", &s, 1000, 10).expect("enough samples");
    assert!(!fds.failed, "{fds:?}");
}

#[test]
fn too_short_a_run_is_not_checked() {
    assert!(check_usage("server", &flat(2, |_| 1, |_| 1), 1000, 10).is_none());
    assert!(check_usage("server", &[], 1000, 10).is_none());
}

fn latencies(n: u64, p99: impl Fn(u64) -> u64, errors: impl Fn(u64) -> u64) -> Vec<Interval> {
    (1..=n)
        .map(|k| Interval {
            t: k * 10,
            calls: 1000,
            errors: errors(k),
            p50_us: 300,
            p99_us: p99(k),
            max_us: p99(k) * 2,
        })
        .collect()
}

#[test]
fn latency_checks() {
    let f = check_latency("h2", &latencies(100, |_| 2_000, |_| 0), 1000, 10);
    assert!(f.iter().all(|f| !f.failed), "{f:?}");
    // p99 climbs from 2 ms to 20 ms.
    let f = check_latency("h2", &latencies(100, |k| 2_000 + k * 180, |_| 0), 1000, 10);
    assert!(f.iter().any(|f| f.what == "p99" && f.failed), "{f:?}");
    // Triples, but only by 1 ms: noise.
    let f = check_latency(
        "h2",
        &latencies(100, |k| if k > 80 { 1_500 } else { 500 }, |_| 0),
        1000,
        10,
    );
    assert!(f.iter().all(|f| !f.failed), "{f:?}");
    // One error, even in the warm-up.
    let f = check_latency(
        "h2",
        &latencies(100, |_| 2_000, |k| u64::from(k == 1)),
        1000,
        10,
    );
    assert!(
        f.iter()
            .any(|f| f.what == "errors" && f.failed && f.end == 1),
        "{f:?}"
    );
    // Too short for latency, errors still counted.
    let f = check_latency("h2", &latencies(1, |_| 2_000, |_| 0), 1000, 10);
    assert_eq!(f.len(), 1);
}

#[test]
#[cfg(target_os = "linux")]
fn reads_its_own_usage() {
    let u = usage(std::process::id(), 7).expect("this process is running");
    assert_eq!(u.t, 7);
    assert!(u.rss_kib > 0 && u.fds > 0, "{u:?}");
    assert!(usage(u32::MAX, 0).is_none());
}

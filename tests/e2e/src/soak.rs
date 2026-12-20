//! The soak run's numbers and the checks on them (#51), shared by
//! `e2e-client soak`, which reports each interval's calls and latency, and
//! `e2e-soak`, which samples every process's memory and descriptors and
//! decides whether the run passed.
//!
//! # Thresholds, and how they were chosen
//!
//! A soak run looks for slow degradation, not for noise, so every check
//! compares the end of the run with its start, after a warm-up, using
//! medians of windows rather than single samples:
//!
//! - **Warm-up** ([`WARMUP_FRACTION`], at least two intervals): allocator
//!   arenas, connection pools, TLS sessions and the steered connections all
//!   settle in the first minutes. Samples before it are reported, not
//!   checked.
//! - **Windows** ([`WINDOW_FRACTION`]): the baseline is the first fifth of
//!   the checked samples, the end the last fifth. A median over a fifth of a
//!   three-hour run is dozens of samples, which a single GC-like spike (an
//!   allocator returning memory late, a slow CI neighbour) can't move.
//! - **Memory** ([`RSS_GROWTH_FRACTION`], [`RSS_GROWTH_MIN_KIB`]): fail when
//!   a process's resident memory grew by more than a quarter of its baseline
//!   *and* by more than 32 MiB. Each process runs a fixed set of connections
//!   and calls, so its memory is flat once warm. A leak of 100 bytes a call
//!   at the nightly's rate (about 800 calls a second) is about 1 GiB over
//!   three hours, far past both limits; allocator fragmentation, observed at
//!   a few MiB on these processes, stays under the absolute floor.
//! - **Descriptors** ([`FD_SLACK`]): fail when a process holds more than 8
//!   descriptors over the most it held in the baseline. The connections are
//!   fixed, so a steady climb is a leaked socket; 8 leaves room for a
//!   reconnect in flight and a steered connection being replaced.
//! - **Latency** ([`P99_FACTOR`], [`P99_MIN_US`]): fail when a client's
//!   unary p99 at the end is more than twice its baseline *and* more than
//!   5 ms above it. Shared CI runners swing p99 by tens of percent
//!   between minutes, so a factor alone would flake; growth past both
//!   is a queue or a timer list that keeps getting longer.
//! - **Errors** ([`ERRORS_ALLOWED`]): none. Every call in the mix is
//!   expected to succeed; a single failure is reported with its status.

use std::collections::BTreeMap;
use std::fmt;

/// The share of the run, from its start, that is warm-up.
pub const WARMUP_FRACTION: f64 = 0.1;
/// The share of the checked samples in each of the baseline and end windows.
pub const WINDOW_FRACTION: f64 = 0.2;
/// Memory growth, as a share of the baseline, past which a run fails (if it
/// is also past [`RSS_GROWTH_MIN_KIB`]).
pub const RSS_GROWTH_FRACTION: f64 = 0.25;
/// Memory growth, in KiB, under which a run never fails.
pub const RSS_GROWTH_MIN_KIB: u64 = 32 * 1024;
/// Descriptors over the baseline's most past which a run fails.
pub const FD_SLACK: u64 = 8;
/// p99 growth, as a factor of the baseline, past which a run fails (if it
/// is also past [`P99_MIN_US`]).
pub const P99_FACTOR: f64 = 2.0;
/// p99 growth, in microseconds, under which a run never fails.
pub const P99_MIN_US: u64 = 5_000;
/// Failed calls a run may have.
pub const ERRORS_ALLOWED: u64 = 0;

/// One interval of one client, as `e2e-client soak` prints it:
/// `SOAK t=<secs> calls=<n> errors=<n> p50_us=<n> p99_us=<n> max_us=<n>`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Interval {
    /// Seconds since the client started, at the end of the interval.
    pub t: u64,
    /// Calls finished in the interval.
    pub calls: u64,
    /// Calls that failed in the interval.
    pub errors: u64,
    /// Unary latency percentiles in the interval, in microseconds.
    pub p50_us: u64,
    /// See `p50_us`.
    pub p99_us: u64,
    /// See `p50_us`.
    pub max_us: u64,
}

impl fmt::Display for Interval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SOAK t={} calls={} errors={} p50_us={} p99_us={} max_us={}",
            self.t, self.calls, self.errors, self.p50_us, self.p99_us, self.max_us
        )
    }
}

impl Interval {
    /// Parses a line [`Display`](fmt::Display) printed; `None` for any other
    /// line.
    pub fn parse(line: &str) -> Option<Self> {
        let rest = line.strip_prefix("SOAK ")?;
        let mut fields = BTreeMap::new();
        for part in rest.split_whitespace() {
            let (name, value) = part.split_once('=')?;
            fields.insert(name, value.parse::<u64>().ok()?);
        }
        Some(Self {
            t: *fields.get("t")?,
            calls: *fields.get("calls")?,
            errors: *fields.get("errors")?,
            p50_us: *fields.get("p50_us")?,
            p99_us: *fields.get("p99_us")?,
            max_us: *fields.get("max_us")?,
        })
    }

    /// The interval of these latencies (in microseconds; sorted in place).
    pub fn from_latencies(t: u64, latencies: &mut [u64], calls: u64, errors: u64) -> Self {
        latencies.sort_unstable();
        Self {
            t,
            calls,
            errors,
            p50_us: percentile(latencies, 0.50),
            p99_us: percentile(latencies, 0.99),
            max_us: latencies.last().copied().unwrap_or(0),
        }
    }
}

/// The `q` quantile (0 to 1) of sorted values, by nearest rank; 0 when empty.
pub fn percentile(sorted: &[u64], q: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = (q * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// One process's resources at one moment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    /// Seconds since the run started.
    pub t: u64,
    /// Resident memory (`VmRSS`), in KiB.
    pub rss_kib: u64,
    /// Open file descriptors.
    pub fds: u64,
}

/// Reads a process's [`Usage`] from `/proc`; `None` once it has exited.
pub fn usage(pid: u32, t: u64) -> Option<Usage> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let rss_kib = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|v| v.split_whitespace().next())
        .and_then(|v| v.parse().ok())?;
    let fds = std::fs::read_dir(format!("/proc/{pid}/fd")).ok()?.count() as u64;
    Some(Usage { t, rss_kib, fds })
}

/// What one check found.
#[derive(Clone, Debug, PartialEq)]
pub struct Finding {
    /// The process or client it is about.
    pub subject: String,
    /// What was measured, for the report: `rss`, `fds`, `p99` or `errors`.
    pub what: &'static str,
    /// The baseline value (median or most, as the check uses).
    pub baseline: u64,
    /// The end value.
    pub end: u64,
    /// Whether it is past its threshold.
    pub failed: bool,
}

/// The baseline and end windows of a series of `n` checked samples:
/// index ranges, each at least one sample.
fn windows(n: usize) -> (std::ops::Range<usize>, std::ops::Range<usize>) {
    let w = ((n as f64 * WINDOW_FRACTION).round() as usize).clamp(1, n.max(1));
    (0..w.min(n), n.saturating_sub(w)..n)
}

fn median(values: &mut [u64]) -> u64 {
    values.sort_unstable();
    percentile(values, 0.5)
}

/// The samples at or after the warm-up of a run of `duration` seconds
/// sampled every `interval` seconds.
fn checked<T: Copy>(series: &[T], t: impl Fn(&T) -> u64, duration: u64, interval: u64) -> Vec<T> {
    let warmup = ((duration as f64 * WARMUP_FRACTION) as u64).max(2 * interval);
    series.iter().copied().filter(|s| t(s) >= warmup).collect()
}

/// Checks one process's memory and descriptors. `None` when too few samples
/// are left after the warm-up (under two).
pub fn check_usage(
    subject: &str,
    series: &[Usage],
    duration: u64,
    interval: u64,
) -> Option<[Finding; 2]> {
    let samples = checked(series, |u| u.t, duration, interval);
    if samples.len() < 2 {
        return None;
    }
    let (base, end) = windows(samples.len());
    let mut base_rss: Vec<u64> = samples[base.clone()].iter().map(|u| u.rss_kib).collect();
    let mut end_rss: Vec<u64> = samples[end.clone()].iter().map(|u| u.rss_kib).collect();
    let (base_rss, end_rss) = (median(&mut base_rss), median(&mut end_rss));
    let growth = end_rss.saturating_sub(base_rss);
    let rss = Finding {
        subject: subject.to_owned(),
        what: "rss",
        baseline: base_rss,
        end: end_rss,
        failed: growth > RSS_GROWTH_MIN_KIB
            && growth as f64 > base_rss as f64 * RSS_GROWTH_FRACTION,
    };
    let base_fds = samples[base].iter().map(|u| u.fds).max().unwrap_or(0);
    let end_fds = samples[end].iter().map(|u| u.fds).max().unwrap_or(0);
    let fds = Finding {
        subject: subject.to_owned(),
        what: "fds",
        baseline: base_fds,
        end: end_fds,
        failed: end_fds > base_fds + FD_SLACK,
    };
    Some([rss, fds])
}

/// Checks one client's latency and errors (errors over the whole run,
/// warm-up included).
pub fn check_latency(
    subject: &str,
    series: &[Interval],
    duration: u64,
    interval: u64,
) -> Vec<Finding> {
    let errors: u64 = series.iter().map(|i| i.errors).sum();
    let mut findings = vec![Finding {
        subject: subject.to_owned(),
        what: "errors",
        baseline: 0,
        end: errors,
        failed: errors > ERRORS_ALLOWED,
    }];
    let samples = checked(series, |i| i.t, duration, interval);
    if samples.len() >= 2 {
        let (base, end) = windows(samples.len());
        let mut b: Vec<u64> = samples[base].iter().map(|i| i.p99_us).collect();
        let mut e: Vec<u64> = samples[end].iter().map(|i| i.p99_us).collect();
        let (b, e) = (median(&mut b), median(&mut e));
        findings.push(Finding {
            subject: subject.to_owned(),
            what: "p99",
            baseline: b,
            end: e,
            failed: e > b + P99_MIN_US && e as f64 > b as f64 * P99_FACTOR,
        });
    }
    findings
}

#[cfg(test)]
mod tests {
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
}

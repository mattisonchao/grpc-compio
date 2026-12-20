//! Regression verdicts from paired runs of two builds.
//!
//! `benches/regress.sh` runs every workload on a base build and a head build
//! in alternating rounds, on the same machine, and writes one line per run:
//! the round, the side (`base` or `head`), then the client's `RESULT` line.
//! [`compare`] pairs the two sides of each round, takes the head/base ratio
//! of throughput and of p99 latency, and flags a workload when
//!
//! - the median ratio is worse than the threshold (by default throughput
//!   10% lower, or p99 25% higher), and
//! - the rounds agree: a one-sided sign test over the rounds rejects "head
//!   is no worse" at `alpha` (by default 0.05; with 8 rounds, at least 7 of
//!   them worse).
//!
//! Pairing within a round cancels most of a shared runner's drift (other
//! tenants, thermal state, frequency scaling), because both builds see it
//! within seconds of each other; the median and the sign test ignore the
//! occasional outlier round. A workload whose head run fails or reports
//! errors where the base run didn't is flagged as broken.

use std::collections::BTreeMap;
use std::fmt::Write as _;

/// One workload: the name, payload size and concurrency of a result line.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Workload {
    /// The RPC kind, with the transport and routing (see
    /// [`Options::workload`](crate::Options::workload)).
    pub name: String,
    /// Payload size in bytes.
    pub size: u64,
    /// Calls in flight.
    pub concurrency: u64,
}

impl std::fmt::Display for Workload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {} B c{}", self.name, self.size, self.concurrency)
    }
}

/// One run's numbers, or none when the run failed.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Run {
    /// Calls (or messages) per second.
    pub qps: f64,
    /// p99 latency, µs.
    pub p99: f64,
    /// Failed calls.
    pub errors: u64,
}

/// The thresholds of a verdict.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Thresholds {
    /// Flag a throughput drop larger than this fraction (0.10: 10%).
    pub qps: f64,
    /// Flag a p99 latency rise larger than this fraction (0.25: 25%).
    pub p99: f64,
    /// The sign test's significance level.
    pub alpha: f64,
}

impl Default for Thresholds {
    fn default() -> Self {
        Thresholds {
            qps: 0.10,
            p99: 0.25,
            alpha: 0.05,
        }
    }
}

/// The verdict on one workload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// Within the thresholds, or not consistently worse.
    Ok,
    /// Consistently better than the thresholds, in throughput or p99.
    Improved,
    /// Consistently worse than a threshold.
    Regressed,
    /// The head build failed or reported errors where the base didn't.
    Broken,
}

impl Verdict {
    fn as_str(self) -> &'static str {
        match self {
            Verdict::Ok => "ok",
            Verdict::Improved => "improved",
            Verdict::Regressed => "regressed",
            Verdict::Broken => "broken",
        }
    }
}

/// One workload's comparison.
#[derive(Debug, Clone, PartialEq)]
pub struct Comparison {
    /// The workload.
    pub workload: Workload,
    /// Rounds in which both builds produced numbers.
    pub rounds: usize,
    /// Median head/base throughput ratio (above 1 is better).
    pub qps_ratio: f64,
    /// Median head/base p99 ratio (below 1 is better).
    pub p99_ratio: f64,
    /// Median throughput of each build.
    pub base_qps: f64,
    /// Median throughput of the head build.
    pub head_qps: f64,
    /// The sign test's p-value for "head throughput is lower".
    pub qps_p: f64,
    /// The sign test's p-value for "head p99 is higher".
    pub p99_p: f64,
    /// The verdict.
    pub verdict: Verdict,
}

/// Every run of one workload, by round and side.
#[derive(Debug, Default)]
struct Pairs {
    base: BTreeMap<u32, Option<Run>>,
    head: BTreeMap<u32, Option<Run>>,
}

/// Reads `regress.sh`'s lines: `round, side, RESULT, framework, workload,
/// size, concurrency, qps, p50, p99, p999, errors`, tab-separated. A run
/// whose numbers are `-` failed. Other lines are ignored.
fn parse(input: &str) -> Result<BTreeMap<Workload, Pairs>, String> {
    let mut workloads: BTreeMap<Workload, Pairs> = BTreeMap::new();
    for (n, line) in input.lines().enumerate() {
        let fields: Vec<&str> = line.split('\t').collect();
        if fields.len() < 12 || fields[2] != "RESULT" {
            continue;
        }
        let bad = |what: &str| format!("line {}: bad {what}: {line:?}", n + 1);
        let round: u32 = fields[0].parse().map_err(|_| bad("round"))?;
        let workload = Workload {
            name: fields[4].to_string(),
            size: fields[5].parse().map_err(|_| bad("size"))?,
            concurrency: fields[6].parse().map_err(|_| bad("concurrency"))?,
        };
        let run = match (
            fields[7].parse::<f64>(),
            fields[9].parse::<f64>(),
            fields[11].parse::<u64>(),
        ) {
            (Ok(qps), Ok(p99), Ok(errors)) => Some(Run { qps, p99, errors }),
            _ => None,
        };
        let pairs = workloads.entry(workload).or_default();
        match fields[1] {
            "base" => pairs.base.insert(round, run),
            "head" => pairs.head.insert(round, run),
            _ => return Err(bad("side")),
        };
    }
    Ok(workloads)
}

fn median(values: &mut [f64]) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    if values.len() % 2 == 1 {
        values[mid]
    } else {
        (values[mid - 1] + values[mid]) / 2.0
    }
}

/// P(X >= k) for X ~ Binomial(n, 1/2): the one-sided sign test's p-value
/// when `k` of `n` rounds went one way.
pub fn sign_test(k: usize, n: usize) -> f64 {
    if n == 0 {
        return 1.0;
    }
    let mut choose = 1.0_f64; // C(n, 0)
    let mut tail = 0.0;
    for i in 0..=n {
        if i >= k {
            tail += choose;
        }
        choose = choose * (n - i) as f64 / (i + 1) as f64;
    }
    tail / 2f64.powi(n as i32)
}

/// Compares every workload in `input` (see the module docs).
pub fn compare(input: &str, thresholds: Thresholds) -> Result<Vec<Comparison>, String> {
    let mut out = Vec::new();
    for (workload, pairs) in parse(input)? {
        let mut qps = Vec::new();
        let mut p99 = Vec::new();
        let mut base_qps = Vec::new();
        let mut head_qps = Vec::new();
        let mut broken = false;
        for (round, base) in &pairs.base {
            let Some(base) = base else { continue };
            match pairs.head.get(round) {
                Some(Some(head)) => {
                    if head.errors > 0 && base.errors == 0 {
                        broken = true;
                    }
                    if base.qps > 0.0 && base.p99 > 0.0 {
                        qps.push(head.qps / base.qps);
                        p99.push(head.p99 / base.p99);
                        base_qps.push(base.qps);
                        head_qps.push(head.qps);
                    }
                }
                Some(None) => broken = true,
                None => {}
            }
        }
        let rounds = qps.len();
        let qps_worse = qps.iter().filter(|r| **r < 1.0).count();
        let qps_better = qps.iter().filter(|r| **r > 1.0).count();
        let p99_worse = p99.iter().filter(|r| **r > 1.0).count();
        let p99_better = p99.iter().filter(|r| **r < 1.0).count();
        let qps_ratio = median(&mut qps);
        let p99_ratio = median(&mut p99);
        let qps_p = sign_test(qps_worse, rounds);
        let p99_p = sign_test(p99_worse, rounds);
        let alpha = thresholds.alpha;
        let verdict = if broken {
            Verdict::Broken
        } else if (qps_ratio < 1.0 - thresholds.qps && qps_p <= alpha)
            || (p99_ratio > 1.0 + thresholds.p99 && p99_p <= alpha)
        {
            Verdict::Regressed
        } else if (qps_ratio > 1.0 + thresholds.qps && sign_test(qps_better, rounds) <= alpha)
            || (p99_ratio < 1.0 - thresholds.p99 && sign_test(p99_better, rounds) <= alpha)
        {
            Verdict::Improved
        } else {
            Verdict::Ok
        };
        out.push(Comparison {
            workload,
            rounds,
            qps_ratio,
            p99_ratio,
            base_qps: median(&mut base_qps),
            head_qps: median(&mut head_qps),
            qps_p,
            p99_p,
            verdict,
        });
    }
    Ok(out)
}

/// Whether any workload regressed or broke.
pub fn failed(comparisons: &[Comparison]) -> bool {
    comparisons
        .iter()
        .any(|c| matches!(c.verdict, Verdict::Regressed | Verdict::Broken))
}

/// A Markdown table of `comparisons`.
pub fn markdown(comparisons: &[Comparison], thresholds: Thresholds) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "Paired rounds on one machine; flagged when the median head/base ratio is past the \
         threshold (throughput -{:.0}%, p99 +{:.0}%) and a one-sided sign test over the rounds \
         gives p <= {}.\n",
        thresholds.qps * 100.0,
        thresholds.p99 * 100.0,
        thresholds.alpha
    );
    s.push_str(
        "| Workload | Rounds | Base QPS | Head QPS | QPS head/base | p99 head/base | Verdict |\n",
    );
    s.push_str("|---|--:|--:|--:|--:|--:|---|\n");
    for c in comparisons {
        let _ = writeln!(
            s,
            "| {} | {} | {:.0} | {:.0} | {:.3} (p={:.3}) | {:.3} (p={:.3}) | {} |",
            c.workload,
            c.rounds,
            c.base_qps,
            c.head_qps,
            c.qps_ratio,
            c.qps_p,
            c.p99_ratio,
            c.p99_p,
            c.verdict.as_str()
        );
    }
    s
}

fn json_number(x: f64) -> String {
    if x.is_finite() {
        format!("{x:.4}")
    } else {
        "null".to_string()
    }
}

fn json_string(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// One JSON object (one line) for the history file: `fields` (already
/// strings, such as the commits and the date) and every comparison.
pub fn json(comparisons: &[Comparison], fields: &[(&str, &str)]) -> String {
    let mut s = String::from("{");
    for (k, v) in fields {
        let _ = write!(s, "{}:{},", json_string(k), json_string(v));
    }
    s.push_str("\"workloads\":[");
    for (i, c) in comparisons.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        let _ = write!(
            s,
            "{{\"name\":{},\"size\":{},\"concurrency\":{},\"rounds\":{},\"base_qps\":{},\
             \"head_qps\":{},\"qps_ratio\":{},\"p99_ratio\":{},\"qps_p\":{},\"p99_p\":{},\
             \"verdict\":\"{}\"}}",
            json_string(&c.workload.name),
            c.workload.size,
            c.workload.concurrency,
            c.rounds,
            json_number(c.base_qps),
            json_number(c.head_qps),
            json_number(c.qps_ratio),
            json_number(c.p99_ratio),
            json_number(c.qps_p),
            json_number(c.p99_p),
            c.verdict.as_str()
        );
    }
    s.push_str("]}");
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(round: u32, side: &str, name: &str, qps: &str, p99: &str, errors: &str) -> String {
        format!(
            "{round}\t{side}\tRESULT\tgrpc-compio\t{name}\t1024\t16\t{qps}\t10.0\t{p99}\t50.0\t{errors}\n"
        )
    }

    /// Rounds of `name` with the given head/base throughput ratios, p99
    /// equal.
    fn rounds(name: &str, ratios: &[f64]) -> String {
        let mut s = String::new();
        for (i, r) in ratios.iter().enumerate() {
            let i = i as u32;
            s += &line(i, "base", name, "10000", "100.0", "0");
            s += &line(i, "head", name, &format!("{}", 10000.0 * r), "100.0", "0");
        }
        s
    }

    fn verdict(input: &str) -> Verdict {
        let c = compare(input, Thresholds::default()).unwrap();
        assert_eq!(c.len(), 1);
        c[0].verdict
    }

    #[test]
    fn sign_test_tails() {
        assert_eq!(sign_test(0, 0), 1.0);
        assert_eq!(sign_test(0, 8), 1.0);
        assert!((sign_test(8, 8) - 1.0 / 256.0).abs() < 1e-12);
        assert!((sign_test(7, 8) - 9.0 / 256.0).abs() < 1e-12);
        assert!((sign_test(6, 8) - 37.0 / 256.0).abs() < 1e-12);
        assert!((sign_test(5, 5) - 1.0 / 32.0).abs() < 1e-12);
    }

    #[test]
    fn consistent_drop_regresses() {
        let input = rounds("unary", &[0.8, 0.85, 0.82, 0.79, 0.9, 0.81, 0.83, 0.84]);
        assert_eq!(verdict(&input), Verdict::Regressed);
    }

    #[test]
    fn noisy_drop_does_not() {
        // The median is past the threshold, but three rounds disagree.
        let input = rounds("unary", &[0.8, 1.1, 0.82, 1.2, 0.85, 1.05, 0.8, 0.81]);
        let c = &compare(&input, Thresholds::default()).unwrap()[0];
        assert!(c.qps_ratio < 0.9, "{c:?}");
        assert_eq!(c.verdict, Verdict::Ok);
    }

    #[test]
    fn small_consistent_drop_is_ok() {
        let input = rounds("unary", &[0.95; 8]);
        assert_eq!(verdict(&input), Verdict::Ok);
    }

    #[test]
    fn consistent_gain_improves() {
        let input = rounds("unary", &[1.3; 8]);
        assert_eq!(verdict(&input), Verdict::Improved);
    }

    #[test]
    fn p99_rise_regresses_and_fall_improves() {
        let mut up = String::new();
        let mut down = String::new();
        for i in 0..8 {
            up += &line(i, "base", "ping-pong", "1000", "100.0", "0");
            up += &line(i, "head", "ping-pong", "1000", "140.0", "0");
            down += &line(i, "base", "ping-pong", "1000", "100.0", "0");
            down += &line(i, "head", "ping-pong", "1000", "60.0", "0");
        }
        assert_eq!(verdict(&up), Verdict::Regressed);
        assert_eq!(verdict(&down), Verdict::Improved);
    }

    #[test]
    fn head_failures_and_errors_break() {
        let mut failed = rounds("unary", &[1.0; 4]);
        failed += &line(4, "base", "unary", "10000", "100.0", "0");
        failed += &line(4, "head", "unary", "-", "-", "-");
        assert_eq!(verdict(&failed), Verdict::Broken);
        let mut errors = rounds("unary", &[1.0; 4]);
        errors += &line(4, "base", "unary", "10000", "100.0", "0");
        errors += &line(4, "head", "unary", "10000", "100.0", "3");
        assert_eq!(verdict(&errors), Verdict::Broken);
    }

    #[test]
    fn unpaired_and_failed_base_rounds_are_skipped() {
        let mut input = rounds("unary", &[1.0; 3]);
        input += &line(3, "base", "unary", "10000", "100.0", "0");
        input += &line(4, "base", "unary", "-", "-", "-");
        input += &line(4, "head", "unary", "10000", "100.0", "0");
        input += &line(5, "base", "unary", "0", "0", "0");
        input += &line(5, "head", "unary", "10000", "100.0", "0");
        input += "noise that is not a result line\n";
        let c = &compare(&input, Thresholds::default()).unwrap()[0];
        assert_eq!((c.rounds, c.verdict), (3, Verdict::Ok));
    }

    #[test]
    fn no_rounds_is_ok_with_no_numbers() {
        let input = line(0, "base", "unary", "-", "-", "-");
        let c = &compare(&input, Thresholds::default()).unwrap()[0];
        assert_eq!((c.rounds, c.verdict), (0, Verdict::Ok));
        assert!(c.qps_ratio.is_nan());
        assert!(json(std::slice::from_ref(c), &[]).contains("\"qps_ratio\":null"));
    }

    #[test]
    fn rejects_bad_lines() {
        for bad in [
            "x\tbase\tRESULT\tf\tunary\t1\t1\t1\t1\t1\t1\t0",
            "0\tbase\tRESULT\tf\tunary\tx\t1\t1\t1\t1\t1\t0",
            "0\tbase\tRESULT\tf\tunary\t1\tx\t1\t1\t1\t1\t0",
            "0\tmid\tRESULT\tf\tunary\t1\t1\t1\t1\t1\t1\t0",
        ] {
            assert!(compare(bad, Thresholds::default()).is_err(), "{bad}");
        }
    }

    #[test]
    fn workloads_are_separate_and_sorted() {
        let mut input = rounds("unary", &[0.7; 8]);
        input += &rounds("ping-pong", &[1.0; 8]);
        let c = compare(&input, Thresholds::default()).unwrap();
        let names: Vec<_> = c.iter().map(|c| c.workload.name.as_str()).collect();
        assert_eq!(names, ["ping-pong", "unary"]);
        assert!(failed(&c));
        assert!(!failed(&c[..1]));
        let md = markdown(&c, Thresholds::default());
        assert!(
            md.contains("| unary 1024 B c16 | 8 | 10000 | 7000 | 0.700"),
            "{md}"
        );
        assert!(md.contains("| regressed |"));
        let js = json(&c, &[("head", "abc\"\\\u{1}")]);
        assert!(
            js.starts_with("{\"head\":\"abc\\\"\\\\\\u0001\",\"workloads\":["),
            "{js}"
        );
        assert!(js.contains("\"verdict\":\"regressed\""));
        assert!(js.contains("\"verdict\":\"ok\""));
        assert_eq!(median(&mut [3.0, 1.0, 2.0, 4.0]), 2.5);
    }
}

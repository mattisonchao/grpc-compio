//! What each simulated test explored, for the CI report: the seeds it ran,
//! the simulations (a seed runs twice under the determinism check), the
//! virtual time they covered, and how often each fault site was reached and
//! fired while it had rules.
//!
//! [`rt::test`](crate::rt::test) keeps a [`Tally`] per test. With
//! `GRPC_COMPIO_SIM_REPORT=<dir>` set, it appends one JSON line per test to
//! `<dir>/<process id>.jsonl` when the test ends, failed or not. The
//! workspace's `xtask sim-report <dir>` turns the lines into a summary.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io::Write as _;
use std::sync::Mutex;
use std::time::Duration;

use super::fault::{self, Site};

/// The variable naming the directory the report lines go to.
pub(crate) const REPORT_ENV: &str = "GRPC_COMPIO_SIM_REPORT";

/// One test's counts over its seeds. Seeds may run on several threads.
#[derive(Default)]
pub(crate) struct Tally(Mutex<Counts>);

#[derive(Default)]
struct Counts {
    seeds: BTreeSet<u64>,
    runs: u64,
    virtual_time: Duration,
    /// Per armed site: reached, fired.
    sites: BTreeMap<Site, (u64, u64)>,
}

impl Tally {
    /// Counts one simulation of `seed` that ran for `elapsed` of virtual
    /// time. Called on the simulation's thread before it ends, while its
    /// fault rules still exist.
    pub(crate) fn add(&self, seed: u64, elapsed: Duration) {
        let stats = fault::stats();
        let mut counts = self.0.lock().unwrap_or_else(|e| e.into_inner());
        counts.seeds.insert(seed);
        counts.runs += 1;
        counts.virtual_time += elapsed;
        for stat in stats {
            let (reached, fired) = counts.sites.entry(stat.site).or_default();
            *reached += stat.reached;
            *fired += stat.fired;
        }
    }

    /// The test's report line: every site, `null` when it never had rules.
    pub(crate) fn line(&self, test: &str, failed: bool) -> String {
        let counts = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let mut line = String::new();
        let _ = write!(
            line,
            r#"{{"test":"{}","failed":{failed},"seeds":{},"runs":{},"virtual_ms":{},"sites":{{"#,
            escape(test),
            counts.seeds.len(),
            counts.runs,
            counts.virtual_time.as_millis(),
        );
        for (i, site) in Site::ALL.into_iter().enumerate() {
            let sep = if i == 0 { "" } else { "," };
            let _ = match counts.sites.get(&site) {
                Some((reached, fired)) => {
                    write!(line, r#"{sep}"{}":[{reached},{fired}]"#, site.name())
                }
                None => write!(line, r#"{sep}"{}":null"#, site.name()),
            };
        }
        line.push_str("}}\n");
        line
    }

    /// Appends the test's line to the report, if `GRPC_COMPIO_SIM_REPORT`
    /// names a directory. Outside any simulation. A report that can't be
    /// written is a warning, not a test failure.
    pub(crate) fn write(&self, test: &str, failed: bool) {
        let Some(dir) = std::env::var_os(REPORT_ENV) else {
            return;
        };
        let dir = std::path::PathBuf::from(dir);
        let path = dir.join(format!("{}.jsonl", std::process::id()));
        let line = self.line(test, failed);
        let written = std::fs::create_dir_all(&dir).and_then(|()| {
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)?
                // One write per line, so lines from tests on other threads
                // don't interleave.
                .write_all(line.as_bytes())
        });
        if let Err(error) = written {
            eprintln!("grpc-compio-sim: can't write the report to {path:?}: {error}");
        }
    }
}

/// `test` as a JSON string body.
fn escape(test: &str) -> String {
    test.replace('\\', "\\\\").replace('"', "\\\"")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_lists_every_site() {
        let tally = Tally::default();
        tally.add(3, Duration::from_millis(1500));
        tally.add(3, Duration::from_millis(1500));
        tally.add(4, Duration::from_millis(500));
        let line = tally.line(r#"a::"b""#, false);
        assert!(
            line.starts_with(
                r#"{"test":"a::\"b\"","failed":false,"seeds":2,"runs":3,"virtual_ms":3500,"sites":{"grpc.client.call":null,"#
            ),
            "{line}"
        );
        assert!(
            line.ends_with("\"grpc.server.shutdown\":null}}\n"),
            "{line}"
        );
        assert_eq!(line.matches(":null").count(), Site::ALL.len());
    }
}

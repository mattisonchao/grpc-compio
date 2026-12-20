//! Workspace tasks.
//!
//! `cargo run -p xtask -- sim-report <dir> [--require-fired <site>...]`
//! reads the report lines that simulated tests write to `<dir>` (with
//! `GRPC_COMPIO_SIM_REPORT=<dir>`, see `grpc_compio::rt::test`) and prints
//! a Markdown summary of the run, for `$GITHUB_STEP_SUMMARY`: the tests and
//! seeds that ran, the simulated time they covered, and each fault site's
//! reaches and fires. With `--require-fired`, it fails if one of the named
//! sites (or, for `all`, any site) never fired: a forcing test that stopped
//! reaching its site.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::process::ExitCode;

use serde_json::Value;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("sim-report") if args.len() >= 2 => {
            let mut required = Vec::new();
            let mut rest = args[2..].iter();
            while let Some(arg) = rest.next() {
                match (arg.as_str(), rest.next()) {
                    ("--require-fired", Some(site)) => required.push(site.clone()),
                    _ => return usage(),
                }
            }
            match sim_report(Path::new(&args[1]), &required) {
                Ok((summary, missing)) => {
                    print!("{summary}");
                    if missing.is_empty() {
                        ExitCode::SUCCESS
                    } else {
                        eprintln!("xtask: these fault sites never fired: {missing:?}");
                        ExitCode::FAILURE
                    }
                }
                Err(error) => {
                    eprintln!("xtask: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        _ => usage(),
    }
}

fn usage() -> ExitCode {
    eprintln!("usage: xtask sim-report <dir> [--require-fired <site>|all]...");
    ExitCode::FAILURE
}

/// One test's line.
struct Test {
    name: String,
    failed: bool,
    seeds: u64,
    runs: u64,
    virtual_ms: u64,
    /// Every site; `None` when the test never armed it.
    sites: BTreeMap<String, Option<(u64, u64)>>,
}

fn parse(line: &str) -> Result<Test, String> {
    let value: Value = serde_json::from_str(line).map_err(|e| format!("{e}: {line}"))?;
    let num = |key: &str| {
        value[key]
            .as_u64()
            .ok_or_else(|| format!("no {key}: {line}"))
    };
    let sites = value["sites"]
        .as_object()
        .ok_or_else(|| format!("no sites: {line}"))?
        .iter()
        .map(|(site, counts)| {
            let counts = counts
                .as_array()
                .map(|c| (c[0].as_u64().unwrap_or(0), c[1].as_u64().unwrap_or(0)));
            (site.clone(), counts)
        })
        .collect();
    Ok(Test {
        name: value["test"].as_str().unwrap_or("?").to_owned(),
        failed: value["failed"].as_bool().unwrap_or(false),
        seeds: num("seeds")?,
        runs: num("runs")?,
        virtual_ms: num("virtual_ms")?,
        sites,
    })
}

/// The summary, and the required sites that never fired.
fn sim_report(dir: &Path, required: &[String]) -> Result<(String, Vec<String>), String> {
    let mut tests = Vec::new();
    let entries = std::fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    for entry in entries {
        let path = entry.map_err(|e| e.to_string())?.path();
        if path.extension().is_some_and(|ext| ext == "jsonl") {
            let text = std::fs::read_to_string(&path).map_err(|e| e.to_string())?;
            for line in text.lines().filter(|l| !l.trim().is_empty()) {
                tests.push(parse(line)?);
            }
        }
    }
    tests.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(summarize(&tests, required))
}

fn summarize(tests: &[Test], required: &[String]) -> (String, Vec<String>) {
    // Per site: tests that armed it, reaches, fires.
    let mut sites: BTreeMap<&str, (u64, u64, u64)> = BTreeMap::new();
    for test in tests {
        for (site, counts) in &test.sites {
            let entry = sites.entry(site).or_default();
            if let Some((reached, fired)) = counts {
                entry.0 += 1;
                entry.1 += reached;
                entry.2 += fired;
            }
        }
    }
    let failed: Vec<&str> = tests
        .iter()
        .filter(|t| t.failed)
        .map(|t| t.name.as_str())
        .collect();
    let seeds: u64 = tests.iter().map(|t| t.seeds).sum();
    let runs: u64 = tests.iter().map(|t| t.runs).sum();
    let virtual_s = tests.iter().map(|t| t.virtual_ms).sum::<u64>() as f64 / 1000.0;
    let (min, max) = (
        tests.iter().map(|t| t.seeds).min().unwrap_or(0),
        tests.iter().map(|t| t.seeds).max().unwrap_or(0),
    );

    let mut out = String::new();
    let _ = writeln!(out, "### compio-sim run\n");
    let _ = writeln!(
        out,
        "- **{}** simulated tests ({} failed), **{seeds}** seeds ({min}–{max} per test), **{runs}** simulations",
        tests.len(),
        failed.len()
    );
    let _ = writeln!(out, "- **{virtual_s:.0} s** of virtual time");
    if !failed.is_empty() {
        let _ = writeln!(out, "- failed: {}", failed.join(", "));
    }
    let _ = writeln!(out, "\n#### Fault sites (`rt::sim::fault`)\n");
    let _ = writeln!(out, "| site | tests that armed it | reached | fired |");
    let _ = writeln!(out, "|---|---:|---:|---:|");
    for (site, (armed, reached, fired)) in &sites {
        let _ = writeln!(out, "| `{site}` | {armed} | {reached} | {fired} |");
    }
    let never: Vec<&str> = sites
        .iter()
        .filter(|(_, (_, _, fired))| *fired == 0)
        .map(|(site, _)| *site)
        .collect();
    let hit = sites.len() - never.len();
    let _ = writeln!(out, "\n{hit} of {} sites fired.", sites.len());
    if !never.is_empty() {
        let _ = writeln!(out, "Never fired: {}.", never.join(", "));
    }
    let missing = never
        .iter()
        .filter(|site| required.iter().any(|r| r == "all" || r == *site))
        .map(|site| (*site).to_owned())
        .collect();
    (out, missing)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LINE: &str = r#"{"test":"a::b","failed":false,"seeds":2,"runs":4,"virtual_ms":2500,"sites":{"grpc.client.call":null,"grpc.timer":[10,3]}}"#;

    #[test]
    fn summary_counts_tests_seeds_and_sites() {
        let mut failed = parse(LINE).unwrap();
        failed.name = "c::d".into();
        failed.failed = true;
        failed.sites.insert("grpc.timer".into(), None);
        let tests = [parse(LINE).unwrap(), failed];
        let (out, missing) = summarize(&tests, &["all".into()]);
        assert!(
            out.contains(
                "**2** simulated tests (1 failed), **4** seeds (2–2 per test), **8** simulations"
            ),
            "{out}"
        );
        assert!(out.contains("**5 s** of virtual time"), "{out}");
        assert!(out.contains("- failed: c::d"), "{out}");
        assert!(out.contains("| `grpc.timer` | 1 | 10 | 3 |"), "{out}");
        assert!(out.contains("| `grpc.client.call` | 0 | 0 | 0 |"), "{out}");
        assert!(out.contains("1 of 2 sites fired."), "{out}");
        assert_eq!(missing, ["grpc.client.call"]);
        let (_, missing) = summarize(&tests, &["grpc.timer".into()]);
        assert!(missing.is_empty());
    }

    #[test]
    fn bad_lines_are_errors() {
        assert!(parse("{").is_err());
        assert!(parse(r#"{"test":"a","sites":{}}"#).is_err());
    }
}

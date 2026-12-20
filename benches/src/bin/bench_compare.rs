//! Reads `benches/regress.sh`'s paired runs and prints the verdict per
//! workload (see `benches::compare`). Exits with 1 when a workload
//! regressed or broke.
//!
//! ```text
//! bench-compare --input raw.tsv [--qps-threshold 0.10] [--p99-threshold 0.25] \
//!     [--alpha 0.05] [--markdown out.md] [--json out.json] [--field key=value]...
//! ```

use std::process::ExitCode;

use benches::compare::{self, Thresholds};

fn run() -> Result<bool, String> {
    let mut input = None;
    let mut markdown = None;
    let mut json = None;
    let mut fields = Vec::new();
    let mut thresholds = Thresholds::default();
    let mut args = std::env::args().skip(1);
    while let Some(name) = args.next() {
        let value = args.next().ok_or_else(|| format!("{name} needs a value"))?;
        let number = |v: &str| v.parse::<f64>().map_err(|e| format!("{name} {v:?}: {e}"));
        match name.as_str() {
            "--input" => input = Some(value),
            "--markdown" => markdown = Some(value),
            "--json" => json = Some(value),
            "--qps-threshold" => thresholds.qps = number(&value)?,
            "--p99-threshold" => thresholds.p99 = number(&value)?,
            "--alpha" => thresholds.alpha = number(&value)?,
            "--field" => {
                let (k, v) = value
                    .split_once('=')
                    .ok_or_else(|| format!("--field {value:?}: expected key=value"))?;
                fields.push((k.to_string(), v.to_string()));
            }
            _ => return Err(format!("unknown option {name}")),
        }
    }
    let input = input.ok_or("--input is required")?;
    let text = std::fs::read_to_string(&input).map_err(|e| format!("{input}: {e}"))?;
    let comparisons = compare::compare(&text, thresholds)?;
    let table = compare::markdown(&comparisons, thresholds);
    print!("{table}");
    if let Some(path) = markdown {
        std::fs::write(&path, &table).map_err(|e| format!("{path}: {e}"))?;
    }
    if let Some(path) = json {
        let fields: Vec<_> = fields
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let line = compare::json(&comparisons, &fields) + "\n";
        std::fs::write(&path, line).map_err(|e| format!("{path}: {e}"))?;
    }
    Ok(compare::failed(&comparisons))
}

fn main() -> ExitCode {
    match run() {
        Ok(false) => ExitCode::SUCCESS,
        Ok(true) => {
            eprintln!("bench-compare: a workload regressed or broke");
            ExitCode::from(1)
        }
        Err(e) => {
            eprintln!("bench-compare: {e}");
            ExitCode::from(2)
        }
    }
}

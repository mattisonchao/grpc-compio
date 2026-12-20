//! `e2e-soak`: the soak run (#51). It runs two `e2e-server`s and four
//! `e2e-client soak`s, as separate processes, for a long time, records
//! every process's memory and descriptors and every client's latency, and
//! fails on errors, leaks or latency growth.
//!
//! ```text
//! e2e-soak [--duration-secs 60] [--interval-secs 10] [--out DIR]
//!          [--cores 2] [--workers 4] [--rate 50] [--no-thresholds]
//! ```
//!
//! - Servers, each with core routing by `shard-id` on `--cores` cores:
//!   `plain` (HTTP/2) and `tls` (HTTP/2 over TLS, and HTTP/3 on the same
//!   port).
//! - Clients, each `--workers` loops at `--rate` calls a second: `h2` and
//!   `steer` (a `CoreAwareChannel`) on `plain`, `tls` and `h3` on `tls`.
//! - Every `--interval-secs` it samples each process's resident memory and
//!   descriptors from `/proc`; each client reports its interval's calls,
//!   failures and unary p50, p99 and max.
//!
//! At the end the clients exit, the servers shut down gracefully, and it
//! writes, into `--out`:
//!
//! - `usage.csv` (`t,process,rss_kib,fds`), `latency.csv`
//!   (`t,client,calls,errors,p50_us,p99_us,max_us`);
//! - `summary.md`: each check, its baseline and end values, and whether it
//!   passed, with the thresholds of [`grpc_compio_e2e::soak`] (where their
//!   reasons are);
//! - each process's stdout and stderr (`<name>.out`, `<name>.err`).
//!
//! It exits 0 when every check passed, 1 otherwise. `--no-thresholds`
//! checks only that every process ran and stopped cleanly and no call
//! failed: for a short run that tests the harness, too short for trends.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::process::Child;
use std::process::ChildStdin;
use std::process::Command;
use std::process::Stdio;
use std::sync::mpsc;
use std::time::Duration;
use std::time::Instant;

use grpc_compio_e2e::flags::Flags;
use grpc_compio_e2e::soak;
use grpc_compio_e2e::soak::Finding;
use grpc_compio_e2e::soak::Interval;
use grpc_compio_e2e::soak::Usage;

type Error = Box<dyn std::error::Error>;

/// A line one of the processes printed.
enum Line {
    Out(String, String),
    Exited(String),
}

/// A process the run started.
struct Proc {
    name: String,
    child: Child,
    stdin: Option<ChildStdin>,
}

/// The directory of this binary, where cargo puts its siblings.
fn sibling(name: &str) -> Result<PathBuf, Error> {
    let exe = std::env::current_exe()?;
    let path = exe.with_file_name(name);
    if path.exists() {
        Ok(path)
    } else {
        Err(format!("{} not found next to {}", name, exe.display()).into())
    }
}

/// Starts a process whose stdout lines go to `lines` (and `<out>/<name>.out`),
/// and whose stderr goes to `<out>/<name>.err`.
fn spawn(
    out: &Path,
    name: &str,
    program: &Path,
    args: &[String],
    lines: &mpsc::Sender<Line>,
) -> Result<Proc, Error> {
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(std::fs::File::create(out.join(format!("{name}.err")))?)
        .spawn()?;
    let stdout = child.stdout.take().expect("stdout is piped");
    let mut log = std::fs::File::create(out.join(format!("{name}.out")))?;
    let (tx, owner) = (lines.clone(), name.to_owned());
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let _ = writeln!(log, "{line}");
            let _ = tx.send(Line::Out(owner.clone(), line));
        }
        let _ = tx.send(Line::Exited(owner));
    });
    let stdin = child.stdin.take();
    Ok(Proc {
        name: name.to_owned(),
        child,
        stdin,
    })
}

/// Waits for `name` to print a line starting with `prefix`, keeping the
/// other lines it reads in `pending`.
fn wait_line(
    lines: &mpsc::Receiver<Line>,
    name: &str,
    prefix: &str,
    within: Duration,
    pending: &mut Vec<Line>,
) -> Result<String, Error> {
    let deadline = Instant::now() + within;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match lines.recv_timeout(left) {
            Ok(Line::Out(who, line)) if who == name && line.starts_with(prefix) => {
                return Ok(line[prefix.len()..].trim().to_owned());
            }
            Ok(Line::Exited(who)) if who == name => {
                return Err(format!("{name} exited before printing {prefix}").into());
            }
            Ok(other) => pending.push(other),
            Err(_) => return Err(format!("{name} printed no {prefix} within {within:?}").into()),
        }
    }
}

struct Run {
    duration: u64,
    interval: u64,
    out: PathBuf,
    thresholds: bool,
    usage: BTreeMap<String, Vec<Usage>>,
    latency: BTreeMap<String, Vec<Interval>>,
    problems: Vec<String>,
}

fn main() {
    match run() {
        Ok(true) => {}
        Ok(false) => std::process::exit(1),
        Err(error) => {
            eprintln!("e2e-soak: {error}");
            std::process::exit(1);
        }
    }
}

fn run() -> Result<bool, Error> {
    let flags = Flags::from_env();
    let duration: u64 = flags.parse_or("duration-secs", 60)?;
    let interval: u64 = flags.parse_or("interval-secs", 10)?;
    let cores: u32 = flags.parse_or("cores", 2)?;
    let workers: u32 = flags.parse_or("workers", 4)?;
    let rate: u32 = flags.parse_or("rate", 50)?;
    if duration == 0 || interval == 0 {
        return Err("--duration-secs and --interval-secs must be positive".into());
    }
    let out = PathBuf::from(flags.get("out").unwrap_or("soak-out"));
    std::fs::create_dir_all(&out)?;
    let certs = out.join("certs");
    std::fs::create_dir_all(&certs)?;
    grpc_compio_e2e::certs::write_certs(&certs)?;
    let (server_bin, client_bin) = (sibling("e2e-server")?, sibling("e2e-client")?);

    let (tx, lines) = mpsc::channel();
    let mut pending = Vec::new();
    let mut procs = Vec::new();
    let cores_s = cores.to_string();
    let server_args = |name: &str, tls: bool| {
        let mut args = vec![
            "--cores".into(),
            cores_s.clone(),
            "--route".into(),
            "--name".into(),
            name.into(),
        ];
        if tls {
            args.extend([
                "--tls-dir".into(),
                certs.display().to_string(),
                "--http3".into(),
            ]);
        }
        args
    };
    procs.push(spawn(
        &out,
        "server-plain",
        &server_bin,
        &server_args("plain", false),
        &tx,
    )?);
    let plain = wait_line(
        &lines,
        "server-plain",
        "LISTENING ",
        Duration::from_secs(30),
        &mut pending,
    )?;
    procs.push(spawn(
        &out,
        "server-tls",
        &server_bin,
        &server_args("tls", true),
        &tx,
    )?);
    let tls = wait_line(
        &lines,
        "server-tls",
        "LISTENING ",
        Duration::from_secs(30),
        &mut pending,
    )?;

    let ca = certs.join("ca.pem").display().to_string();
    let common = [
        "--cores".to_owned(),
        cores.to_string(),
        "--duration-secs".to_owned(),
        duration.to_string(),
        "--interval-secs".to_owned(),
        interval.to_string(),
        "--workers".to_owned(),
        workers.to_string(),
        "--rate".to_owned(),
        rate.to_string(),
    ];
    let plain_url = format!("http://{plain}");
    // The address the server printed; the client checks the name localhost.
    let tls_url = format!("https://{tls}");
    let clients: [(&str, Vec<&str>); 4] = [
        ("h2", vec!["--target", &plain_url]),
        ("steer", vec!["--target", &plain_url, "--steer"]),
        ("tls", vec!["--target", &tls_url, "--tls-ca", &ca]),
        ("h3", vec!["--target", &tls_url, "--tls-ca", &ca, "--http3"]),
    ];
    let started = Instant::now();
    for (name, extra) in &clients {
        let mut args = vec!["soak".to_owned()];
        args.extend(extra.iter().map(|s| (*s).to_owned()));
        args.extend(common.iter().cloned());
        procs.push(spawn(
            &out,
            &format!("client-{name}"),
            &client_bin,
            &args,
            &tx,
        )?);
    }
    drop(tx);

    let mut run = Run {
        duration,
        interval,
        out: out.clone(),
        thresholds: !flags.has("no-thresholds"),
        usage: BTreeMap::new(),
        latency: BTreeMap::new(),
        problems: Vec::new(),
    };
    let mut ok_clients = 0;
    for line in pending.drain(..) {
        take(&mut run, line, &mut ok_clients);
    }
    // Sample until the clients are done (they stop at --duration-secs), and
    // give them a minute past it.
    let mut next = Duration::from_secs(interval);
    let limit = Duration::from_secs(duration + 60);
    while ok_clients < clients.len() as u32 && started.elapsed() < limit {
        let wait = next.saturating_sub(started.elapsed());
        match lines.recv_timeout(wait) {
            Ok(line) => take(&mut run, line, &mut ok_clients),
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
        if started.elapsed() >= next {
            let t = next.as_secs();
            for p in &procs {
                if let Some(u) = soak::usage(p.child.id(), t) {
                    run.usage.entry(p.name.clone()).or_default().push(u);
                }
            }
            next += Duration::from_secs(interval);
        }
    }
    if ok_clients < clients.len() as u32 {
        run.problems.push(format!(
            "{} of {} clients finished with OK",
            ok_clients,
            clients.len()
        ));
    }

    // Clients exit on their own; servers shut down gracefully.
    for p in &mut procs {
        if p.name.starts_with("server-")
            && let Some(mut stdin) = p.stdin.take()
        {
            let _ = writeln!(stdin, "shutdown");
        }
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    for p in &mut procs {
        loop {
            match p.child.try_wait()? {
                Some(status) if status.success() => break,
                Some(status) => {
                    run.problems
                        .push(format!("{} exited with {status}", p.name));
                    break;
                }
                None if Instant::now() > deadline => {
                    run.problems
                        .push(format!("{} did not exit; killed", p.name));
                    let _ = p.child.kill();
                    let _ = p.child.wait();
                    break;
                }
                None => std::thread::sleep(Duration::from_millis(50)),
            }
        }
    }
    report(&run)
}

/// Takes a client's interval or its final `OK`.
fn take(run: &mut Run, line: Line, ok_clients: &mut u32) {
    if let Line::Out(who, text) = line {
        if let Some(i) = Interval::parse(&text) {
            run.latency
                .entry(who.trim_start_matches("client-").to_owned())
                .or_default()
                .push(i);
        } else if text.starts_with("OK soak") {
            *ok_clients += 1;
        }
    }
}

/// Writes the CSV files and the summary, and says whether the run passed.
fn report(run: &Run) -> Result<bool, Error> {
    let mut usage = String::from("t,process,rss_kib,fds\n");
    for (name, series) in &run.usage {
        for u in series {
            writeln!(usage, "{},{name},{},{}", u.t, u.rss_kib, u.fds)?;
        }
    }
    std::fs::write(run.out.join("usage.csv"), usage)?;
    let mut latency = String::from("t,client,calls,errors,p50_us,p99_us,max_us\n");
    for (name, series) in &run.latency {
        for i in series {
            writeln!(
                latency,
                "{},{name},{},{},{},{},{}",
                i.t, i.calls, i.errors, i.p50_us, i.p99_us, i.max_us
            )?;
        }
    }
    std::fs::write(run.out.join("latency.csv"), latency)?;

    let mut findings: Vec<Finding> = Vec::new();
    for (name, series) in &run.usage {
        if let Some(pair) = soak::check_usage(name, series, run.duration, run.interval) {
            findings.extend(pair);
        }
    }
    for (name, series) in &run.latency {
        findings.extend(soak::check_latency(
            name,
            series,
            run.duration,
            run.interval,
        ));
    }
    // Without thresholds, only errors count.
    let failed = |f: &Finding| f.failed && (run.thresholds || f.what == "errors");
    let passed = run.problems.is_empty() && !findings.iter().any(failed);

    let calls: u64 = run.latency.values().flatten().map(|i| i.calls).sum();
    let mut md = String::new();
    writeln!(md, "## Soak: {}", if passed { "passed" } else { "FAILED" })?;
    writeln!(md)?;
    writeln!(
        md,
        "{} s, sampled every {} s; {calls} calls over {} clients.{}",
        run.duration,
        run.interval,
        run.latency.len(),
        if run.thresholds {
            ""
        } else {
            " Thresholds off (--no-thresholds): errors only."
        }
    )?;
    writeln!(md)?;
    for problem in &run.problems {
        writeln!(md, "- **{problem}**")?;
    }
    if !run.problems.is_empty() {
        writeln!(md)?;
    }
    writeln!(md, "| Process | Check | Baseline | End | Result |")?;
    writeln!(md, "| --- | --- | --- | --- | --- |")?;
    for f in &findings {
        let unit = match f.what {
            "rss" => " KiB",
            "p99" => " µs",
            _ => "",
        };
        writeln!(
            md,
            "| {} | {} | {}{unit} | {}{unit} | {} |",
            f.subject,
            f.what,
            f.baseline,
            f.end,
            if failed(f) { "FAILED" } else { "ok" }
        )?;
    }
    writeln!(md)?;
    writeln!(
        md,
        "Thresholds: memory +{:.0} % and +{} MiB; descriptors +{}; p99 ×{} and +{} ms; errors {}. Warm-up {:.0} % of the run; windows {:.0} % each.",
        soak::RSS_GROWTH_FRACTION * 100.0,
        soak::RSS_GROWTH_MIN_KIB / 1024,
        soak::FD_SLACK,
        soak::P99_FACTOR,
        soak::P99_MIN_US / 1000,
        soak::ERRORS_ALLOWED,
        soak::WARMUP_FRACTION * 100.0,
        soak::WINDOW_FRACTION * 100.0,
    )?;
    std::fs::write(run.out.join("summary.md"), &md)?;
    print!("{md}");
    Ok(passed)
}

//! Runs the e2e binaries as separate processes and checks what they print.
//!
//! A [`Scenario`] owns its processes and a deadline: every wait is bounded
//! by it, so a hung process fails the scenario instead of the whole run.
//! When a scenario fails (panics), it prints every process's output, then
//! kills whatever still runs.

use std::io::BufRead;
use std::io::BufReader;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::process::Child;
use std::process::ChildStdin;
use std::process::Command;
use std::process::ExitStatus;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

/// The binaries under test.
pub const SERVER: &str = env!("CARGO_BIN_EXE_e2e-server");
pub const CLIENT: &str = env!("CARGO_BIN_EXE_e2e-client");
pub const CONTROL_PLANE: &str = env!("CARGO_BIN_EXE_e2e-control-plane");

/// What a process printed so far, and whether its output has ended.
#[derive(Default)]
struct Output {
    /// Every line, both streams interleaved, stderr's marked.
    log: Vec<String>,
    /// Stdout's lines only.
    stdout: Vec<String>,
    /// Output streams that reached their end (2 when both did).
    ended: u8,
}

#[derive(Default)]
struct Shared {
    output: Mutex<Output>,
    changed: Condvar,
}

impl Shared {
    fn record(&self, line: Option<(bool, String)>) {
        let mut output = self.output.lock().expect("no reader panics holding it");
        match line {
            Some((true, line)) => {
                output.log.push(line.clone());
                output.stdout.push(line);
            }
            Some((false, line)) => output.log.push(format!("[stderr] {line}")),
            None => output.ended += 1,
        }
        self.changed.notify_all();
    }
}

/// Copies `stream` line by line into `shared`, from a thread.
fn tee(stream: impl Read + Send + 'static, is_stdout: bool, shared: Arc<Shared>) {
    std::thread::spawn(move || {
        for line in BufReader::new(stream).lines() {
            match line {
                Ok(line) => shared.record(Some((is_stdout, line))),
                Err(_) => break,
            }
        }
        shared.record(None);
    });
}

/// One process of a scenario.
struct Proc {
    name: String,
    child: Child,
    stdin: Option<ChildStdin>,
    shared: Arc<Shared>,
    status: Option<ExitStatus>,
}

/// A process's index in its scenario.
#[derive(Clone, Copy, Debug)]
pub struct Pid(usize);

/// One end-to-end scenario: its processes, its directory and its deadline.
pub struct Scenario {
    name: String,
    dir: PathBuf,
    deadline: Instant,
    procs: Vec<Proc>,
}

impl Scenario {
    /// A scenario that must finish within `timeout`, with an empty
    /// directory of its own.
    pub fn new(name: &str, timeout: Duration) -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join("e2e")
            .join(format!("{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("the scenario directory can be made");
        Scenario {
            name: name.to_owned(),
            dir,
            deadline: Instant::now() + timeout,
            procs: Vec::new(),
        }
    }

    /// The scenario's own directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Starts `program` with `args`, its output captured.
    pub fn spawn(&mut self, name: &str, program: &str, args: &[&str]) -> Pid {
        self.spawn_with_env(name, program, args, &[])
    }

    /// Starts `program` with `args` and extra environment variables.
    pub fn spawn_with_env(
        &mut self,
        name: &str,
        program: &str,
        args: &[&str],
        env: &[(&str, &str)],
    ) -> Pid {
        let mut command = Command::new(program);
        command
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (key, value) in env {
            command.env(key, value);
        }
        let mut child = command
            .spawn()
            .unwrap_or_else(|e| panic!("{}: can't start {program}: {e}", self.name));
        let shared = Arc::new(Shared::default());
        tee(child.stdout.take().expect("piped"), true, shared.clone());
        tee(child.stderr.take().expect("piped"), false, shared.clone());
        let stdin = child.stdin.take();
        self.procs.push(Proc {
            name: format!("{name} ({program} {})", args.join(" ")),
            child,
            stdin,
            shared,
            status: None,
        });
        Pid(self.procs.len() - 1)
    }

    fn left(&self, what: &str) -> Duration {
        self.deadline
            .checked_duration_since(Instant::now())
            .unwrap_or_else(|| panic!("{}: timed out {what}", self.name))
    }

    /// Waits for a stdout line of `pid` that starts with `prefix`, and
    /// returns the rest of it.
    pub fn wait_line(&self, pid: Pid, prefix: &str) -> String {
        let proc = &self.procs[pid.0];
        let what = format!("waiting for {:?} from {}", prefix, proc.name);
        let mut output = proc
            .shared
            .output
            .lock()
            .expect("no reader panics holding it");
        loop {
            if let Some(line) = output.stdout.iter().find(|l| l.starts_with(prefix)) {
                return line[prefix.len()..].trim().to_owned();
            }
            if output.ended == 2 {
                panic!("{}: {what}: its output ended", self.name);
            }
            let left = self.left(&what);
            output = proc
                .shared
                .changed
                .wait_timeout(output, left.min(Duration::from_millis(200)))
                .expect("no reader panics holding it")
                .0;
        }
    }

    /// Waits for a `LISTENING <addr>` line and returns the address.
    pub fn wait_listening(&self, pid: Pid) -> String {
        self.wait_line(pid, "LISTENING ")
    }

    /// Writes `line` to the stdin of `pid`.
    pub fn send(&mut self, pid: Pid, line: &str) {
        let proc = &mut self.procs[pid.0];
        let stdin = proc.stdin.as_mut().expect("stdin is still open");
        writeln!(stdin, "{line}")
            .and_then(|()| stdin.flush())
            .unwrap_or_else(|e| panic!("writing to {}: {e}", proc.name));
    }

    /// Whether `pid` is still running.
    pub fn is_running(&mut self, pid: Pid) -> bool {
        let proc = &mut self.procs[pid.0];
        if proc.status.is_none() {
            proc.status = proc.child.try_wait().expect("the child can be polled");
        }
        proc.status.is_none()
    }

    /// Waits for `pid` to exit, and returns its status.
    pub fn wait_exit(&mut self, pid: Pid) -> ExitStatus {
        let what = format!("waiting for {} to exit", self.procs[pid.0].name);
        while self.is_running(pid) {
            self.left(&what);
            std::thread::sleep(Duration::from_millis(20));
        }
        // Its output may still be in the pipes.
        let proc = &self.procs[pid.0];
        let mut output = proc
            .shared
            .output
            .lock()
            .expect("no reader panics holding it");
        while output.ended < 2 {
            let left = self.left(&what);
            output = proc
                .shared
                .changed
                .wait_timeout(output, left.min(Duration::from_millis(200)))
                .expect("no reader panics holding it")
                .0;
        }
        proc.status.expect("it exited")
    }

    /// Waits for `pid` to exit 0, and returns its stdout.
    pub fn expect_success(&mut self, pid: Pid) -> Vec<String> {
        let status = self.wait_exit(pid);
        let proc = &self.procs[pid.0];
        assert!(
            status.success(),
            "{}: {} exited with {status}",
            self.name,
            proc.name
        );
        proc.shared
            .output
            .lock()
            .expect("no reader panics holding it")
            .stdout
            .clone()
    }

    /// Runs a client to the end, expecting it to exit 0 and print a line
    /// starting with `OK`, which it returns.
    pub fn run_ok(&mut self, name: &str, args: &[&str], env: &[(&str, &str)]) -> String {
        let pid = self.spawn_with_env(name, CLIENT, args, env);
        let stdout = self.expect_success(pid);
        stdout
            .into_iter()
            .find(|l| l.starts_with("OK"))
            .unwrap_or_else(|| panic!("{}: {name} printed no OK line", self.name))
    }

    /// Shuts a server down gracefully and expects it to stop cleanly.
    pub fn stop_server(&mut self, pid: Pid) {
        self.send(pid, "shutdown");
        let stdout = self.expect_success(pid);
        assert!(
            stdout.iter().any(|l| l == "STOPPED"),
            "{}: the server didn't print STOPPED",
            self.name
        );
    }

    fn dump(&self) {
        eprintln!(
            "==== e2e scenario {} failed; output of its processes:",
            self.name
        );
        for proc in &self.procs {
            eprintln!("---- {} ({:?})", proc.name, proc.status);
            if let Ok(output) = proc.shared.output.lock() {
                for line in &output.log {
                    eprintln!("  {line}");
                }
            }
        }
        eprintln!("==== end of {}", self.name);
    }
}

impl Drop for Scenario {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.dump();
        }
        for proc in &mut self.procs {
            if proc.status.is_none() && matches!(proc.child.try_wait(), Ok(None)) {
                let _ = proc.child.kill();
                let _ = proc.child.wait();
            }
        }
        if !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

/// Writes a CA (`ca.pem`) and a certificate it signed for `localhost`
/// (`cert.pem`, `key.pem`) into `dir`.
pub fn write_certs(dir: &Path) {
    use rcgen::BasicConstraints;
    use rcgen::CertificateParams;
    use rcgen::CertifiedIssuer;
    use rcgen::DnType;
    use rcgen::IsCa;
    use rcgen::KeyPair;

    let mut ca = CertificateParams::new(Vec::<String>::new()).expect("no names");
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.distinguished_name
        .push(DnType::CommonName, "grpc-compio e2e CA");
    let ca = CertifiedIssuer::self_signed(ca, KeyPair::generate().expect("a key"))
        .expect("the CA signs itself");
    let leaf = CertificateParams::new(vec!["localhost".to_owned()]).expect("a DNS name");
    let key = KeyPair::generate().expect("a key");
    let cert = leaf.signed_by(&key, &ca).expect("the CA signs it");
    std::fs::write(dir.join("ca.pem"), ca.pem()).expect("ca.pem is written");
    std::fs::write(dir.join("cert.pem"), cert.pem()).expect("cert.pem is written");
    std::fs::write(dir.join("key.pem"), key.serialize_pem()).expect("key.pem is written");
}

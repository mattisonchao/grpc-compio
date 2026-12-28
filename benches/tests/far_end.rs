//! `compio-server` stops when the far end of its `bridge` or `forward`
//! routing can't start. Without a far end every call fails, and a comparison
//! would count that against the build it measures.

use std::io::Read;
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// How long the server gets to stop. A slot waits a second for a held port
/// before it fails; the rest is for a loaded machine.
const PATIENCE: Duration = Duration::from_secs(20);

fn stops_when_the_far_ends_port_is_held(routing: &str) {
    // The far end listens on the port after the server's.
    let held = TcpListener::bind("127.0.0.1:0").expect("a free port");
    let far = held.local_addr().expect("the held port").port();
    let addr = format!("127.0.0.1:{}", far - 1);
    let mut server = Command::new(env!("CARGO_BIN_EXE_compio-server"))
        .args(["--addr", &addr, "--threads", "1", "--routing", routing])
        .stderr(Stdio::piped())
        .spawn()
        .expect("compio-server runs");

    let started = Instant::now();
    let status = loop {
        if let Some(status) = server.try_wait().expect("the server's status") {
            break status;
        }
        if started.elapsed() > PATIENCE {
            server.kill().expect("the server is still there");
            server.wait().expect("the killed server's status");
            panic!("the server runs on without its far end ({routing})");
        }
        std::thread::sleep(Duration::from_millis(20));
    };

    let mut said = String::new();
    let mut stderr = server.stderr.take().expect("stderr is piped");
    stderr.read_to_string(&mut said).expect("what it said");
    assert!(!status.success(), "it ended well ({routing}): {said}");
    assert!(
        said.contains("in use"),
        "it doesn't say why ({routing}): {said}"
    );
}

#[test]
fn forwarding_stops_without_its_far_end() {
    stops_when_the_far_ends_port_is_held("forward");
}

#[test]
fn a_bridge_stops_without_its_far_end() {
    stops_when_the_far_ends_port_is_held("bridge");
}

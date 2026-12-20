//! Multi-process end-to-end scenarios: `e2e-server`, `e2e-client`,
//! `e2e-control-plane` and `e2e-soak` run as separate processes over real sockets, as a
//! deployment runs them. Each scenario has a deadline, and a failing one
//! prints every process's output.
//!
//! Linux only: steering needs `SO_REUSEPORT` spreading and the HTTP/3
//! steering program. Real processes and sockets can't run under compio-sim.
#![cfg(all(target_os = "linux", not(compio_sim)))]

mod harness;

use std::time::Duration;

use harness::{CONTROL_PLANE, Pid, SERVER, SOAK, Scenario, write_certs};

/// Every scenario's deadline: generous, for loaded CI machines.
const TIMEOUT: Duration = Duration::from_secs(90);

/// How the client reaches the server.
#[derive(Clone, Copy, Debug)]
enum Transport {
    /// HTTP/2 over plain TCP.
    Plain,
    /// HTTP/2 over TLS.
    Tls,
    /// HTTP/3 (QUIC, TLS 1.3); the server serves HTTP/2 on the same port.
    Http3,
}

/// A running server and the client flags that reach it.
struct Started {
    pid: Pid,
    addr: String,
    client_flags: Vec<String>,
}

/// Starts `e2e-server` on `cores` cores with `extra` flags.
fn start_server(
    scenario: &mut Scenario,
    transport: Transport,
    cores: u32,
    extra: &[&str],
) -> Started {
    let mut args = vec!["--cores".to_owned(), cores.to_string()];
    let certs = scenario.dir().join("certs");
    if !matches!(transport, Transport::Plain) {
        std::fs::create_dir_all(&certs).expect("the certs directory can be made");
        if !certs.join("ca.pem").exists() {
            write_certs(&certs);
        }
        args.extend(["--tls-dir".to_owned(), certs.display().to_string()]);
    }
    if matches!(transport, Transport::Http3) {
        args.push("--http3".to_owned());
    }
    args.extend(extra.iter().map(|a| (*a).to_owned()));
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let pid = scenario.spawn("server", SERVER, &args);
    let addr = scenario.wait_listening(pid);
    let scheme = match transport {
        Transport::Plain => "http",
        Transport::Tls | Transport::Http3 => "https",
    };
    let mut client_flags = vec!["--target".to_owned(), format!("{scheme}://{addr}")];
    if !matches!(transport, Transport::Plain) {
        client_flags.extend([
            "--tls-ca".to_owned(),
            certs.join("ca.pem").display().to_string(),
        ]);
    }
    if matches!(transport, Transport::Http3) {
        client_flags.push("--http3".to_owned());
    }
    Started {
        pid,
        addr,
        client_flags,
    }
}

/// `command`, then the server's client flags, then `extra`.
fn client_args<'a>(command: &'a str, server: &'a Started, extra: &[&'a str]) -> Vec<&'a str> {
    let mut args = vec![command];
    args.extend(server.client_flags.iter().map(String::as_str));
    args.extend_from_slice(extra);
    args
}

fn smoke(name: &str, transport: Transport) {
    let mut scenario = Scenario::new(name, TIMEOUT);
    let server = start_server(&mut scenario, transport, 2, &[]);
    let ok = scenario.run_ok("client", &client_args("smoke", &server, &[]), &[]);
    assert!(ok.starts_with("OK smoke"), "{ok}");
    scenario.stop_server(server.pid);
}

#[test]
fn smoke_h2() {
    smoke("smoke_h2", Transport::Plain);
}

#[test]
fn smoke_tls() {
    smoke("smoke_tls", Transport::Tls);
}

#[test]
fn smoke_http3() {
    smoke("smoke_http3", Transport::Http3);
}

/// Several clients at once, each its own process.
#[test]
fn concurrent_clients() {
    let mut scenario = Scenario::new("concurrent_clients", TIMEOUT);
    let server = start_server(&mut scenario, Transport::Tls, 4, &[]);
    let clients: Vec<Pid> = (0..6)
        .map(|i| {
            let args = client_args("smoke", &server, &["--calls", "200"]);
            scenario.spawn(&format!("client-{i}"), harness::CLIENT, &args)
        })
        .collect();
    for client in clients {
        scenario.expect_success(client);
    }
    scenario.stop_server(server.pid);
}

fn routing(name: &str, transport: Transport) {
    let mut scenario = Scenario::new(name, TIMEOUT);
    let server = start_server(&mut scenario, transport, 4, &["--route"]);
    let ok = scenario.run_ok(
        "client",
        &client_args("routing", &server, &["--cores", "4", "--keys", "16"]),
        &[],
    );
    assert!(ok.starts_with("OK routing"), "{ok}");
    scenario.stop_server(server.pid);
}

#[test]
fn routing_h2() {
    routing("routing_h2", Transport::Plain);
}

#[test]
fn routing_http3() {
    routing("routing_http3", Transport::Http3);
}

fn steering(name: &str, transport: Transport) {
    let mut scenario = Scenario::new(name, TIMEOUT);
    let server = start_server(&mut scenario, transport, 4, &["--route"]);
    let ok = scenario.run_ok(
        "client",
        &client_args("steering", &server, &["--cores", "4", "--keys", "8"]),
        &[],
    );
    assert!(ok.starts_with("OK steering"), "{ok}");
    scenario.stop_server(server.pid);
}

/// `CONNECT core-K` on plain TCP.
#[test]
fn steering_h2() {
    steering("steering_h2", Transport::Plain);
}

/// `CONNECT core-K` before the TLS handshake.
#[test]
fn steering_tls() {
    steering("steering_tls", Transport::Tls);
}

/// Connection IDs that name the core, and the kernel steering program.
#[test]
fn steering_http3() {
    steering("steering_http3", Transport::Http3);
}

/// A graceful shutdown while a stream is open: the stream finishes, new
/// connections are refused, and the server exits 0 once it has.
fn shutdown_with_live_stream(name: &str, transport: Transport, stream: &str) {
    let mut scenario = Scenario::new(name, TIMEOUT);
    let server = start_server(&mut scenario, transport, 2, &[]);
    let args = client_args("shutdown-stream", &server, &["--stream", stream]);
    let client = scenario.spawn("client", harness::CLIENT, &args);
    scenario.wait_line(client, "STREAM-OPEN");
    scenario.send(server.pid, "shutdown");
    scenario.wait_line(server.pid, "SHUTTING-DOWN");
    // Let the GOAWAY reach the client while the stream is still open.
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        scenario.is_running(server.pid),
        "the server stopped with a stream open"
    );
    scenario.send(client, "go");
    let stdout = scenario.expect_success(client);
    assert!(
        stdout.iter().any(|l| l.starts_with("STREAM-DONE")),
        "{stdout:?}"
    );
    let stdout = scenario.expect_success(server.pid);
    assert!(stdout.iter().any(|l| l == "STOPPED"), "{stdout:?}");
}

#[test]
fn shutdown_bidi_h2() {
    shutdown_with_live_stream("shutdown_bidi_h2", Transport::Plain, "bidi");
}

#[test]
fn shutdown_server_stream_tls() {
    shutdown_with_live_stream("shutdown_server_stream_tls", Transport::Tls, "server");
}

#[test]
fn shutdown_bidi_http3() {
    shutdown_with_live_stream("shutdown_bidi_http3", Transport::Http3, "bidi");
}

/// An xDS client balances over two servers that a control plane names.
#[test]
fn xds_round_robin() {
    let mut scenario = Scenario::new("xds_round_robin", TIMEOUT);
    let a = start_server(&mut scenario, Transport::Plain, 1, &["--name", "a"]);
    let b = start_server(&mut scenario, Transport::Plain, 1, &["--name", "b"]);
    let resources = format!(
        r#"{{
  "listeners": [{{"name": "e2e", "route_config": "rc"}}],
  "route_configs": [{{"name": "rc", "virtual_hosts": [{{"domains": ["*"], "routes": [
    {{"prefix": "/", "cluster": "backends"}}
  ]}}]}}],
  "clusters": [{{"name": "backends", "lb_policy": "round_robin"}}],
  "endpoints": [{{"name": "backends", "addresses": ["{}", "{}"]}}]
}}"#,
        a.addr, b.addr
    );
    let scenario_file = scenario.dir().join("resources.json");
    std::fs::write(&scenario_file, resources).expect("the resources are written");
    let control_plane = scenario.spawn(
        "control-plane",
        CONTROL_PLANE,
        &["--scenario", &scenario_file.display().to_string()],
    );
    let xds_addr = scenario.wait_listening(control_plane);
    let bootstrap = format!(
        r#"{{
  "xds_servers": [{{"server_uri": "{xds_addr}", "channel_creds": [{{"type": "insecure"}}], "server_features": ["xds_v3"]}}],
  "node": {{"id": "e2e-client", "locality": {{"zone": "e2e"}}}}
}}"#
    );
    let bootstrap_file = scenario.dir().join("bootstrap.json");
    std::fs::write(&bootstrap_file, bootstrap).expect("the bootstrap is written");
    let bootstrap_file = bootstrap_file.display().to_string();
    let ok = scenario.run_ok(
        "client",
        &[
            "xds",
            "--target",
            "xds:///e2e",
            "--expect",
            "a,b",
            "--calls",
            "40",
        ],
        &[("GRPC_XDS_BOOTSTRAP", &bootstrap_file)],
    );
    // Round robin: both answered, about evenly.
    let counts: Vec<u32> = ok
        .split_whitespace()
        .filter_map(|kv| kv.split_once('=')?.1.parse().ok())
        .collect();
    assert_eq!(counts.len(), 2, "{ok}");
    assert!(counts.iter().all(|&n| n >= 10), "uneven: {ok}");
    scenario.stop_server(a.pid);
    scenario.stop_server(b.pid);
}

/// The soak run (#51) for a few seconds: too short for its trend checks
/// (`--no-thresholds`), but every server and client starts, every process
/// is sampled, every client reports each interval with no failed call, and
/// everything stops cleanly.
#[test]
fn soak_short() {
    let mut scenario = Scenario::new("soak_short", TIMEOUT);
    let out = scenario.dir().join("soak");
    let out_arg = out.display().to_string();
    let args = [
        "--duration-secs",
        "12",
        "--interval-secs",
        "2",
        "--rate",
        "20",
        "--no-thresholds",
        "--out",
        &out_arg,
    ];
    let pid = scenario.spawn("soak", SOAK, &args);
    let stdout = scenario.expect_success(pid);
    assert!(stdout.iter().any(|l| l == "## Soak: passed"), "{stdout:?}");
    let usage = std::fs::read_to_string(out.join("usage.csv")).expect("usage.csv");
    for process in [
        "server-plain",
        "server-tls",
        "client-h2",
        "client-steer",
        "client-tls",
        "client-h3",
    ] {
        assert!(
            usage.lines().any(|l| l.split(',').nth(1) == Some(process)),
            "{process} was never sampled:\n{usage}"
        );
    }
    let latency = std::fs::read_to_string(out.join("latency.csv")).expect("latency.csv");
    for client in ["h2", "steer", "tls", "h3"] {
        let intervals: Vec<Vec<&str>> = latency
            .lines()
            .map(|l| l.split(',').collect::<Vec<_>>())
            .filter(|f| f.get(1) == Some(&client))
            .collect();
        assert_eq!(intervals.len(), 6, "{client}:\n{latency}");
        assert!(
            intervals.iter().all(|f| f[2] != "0" && f[3] == "0"),
            "{client} had an interval with no calls or a failed call:\n{latency}"
        );
    }
    assert!(out.join("summary.md").exists());
}

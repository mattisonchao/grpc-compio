//! A proxy in the environment that can't be used (not `http://`, or no
//! host) is ignored with a warning, and the channel connects directly. The
//! environment is process-global, so each case runs in a child process of
//! this test binary.

use std::process::Command;

use grpc_compio::client::{Endpoint, GrpcService};
use grpc_compio::server::Server;
use grpc_compio::{Request, Status, rt};

use crate::common::script::{path, script};
use crate::common::start;

/// Set in the child, so `child` knows it was started by the parent.
const CHILD: &str = "GRPC_COMPIO_TEST_UNUSABLE_PROXY_CHILD";

/// Every variable a proxy setting is read from, cleared in the child.
const PROXY_VARS: [&str; 10] = [
    "grpc_proxy",
    "GRPC_PROXY",
    "https_proxy",
    "HTTPS_PROXY",
    "http_proxy",
    "HTTP_PROXY",
    "no_grpc_proxy",
    "NO_GRPC_PROXY",
    "no_proxy",
    "NO_PROXY",
];

/// Each unusable `grpc_proxy` value: the call still goes through, directly.
#[test]
fn an_unusable_proxy_from_the_environment_is_ignored() {
    for proxy in ["socks5://127.0.0.1:1", "http://"] {
        let mut child = Command::new(std::env::current_exe().unwrap());
        child.args([
            "--ignored",
            "--exact",
            "proxy_env_invalid::child",
            "--test-threads=1",
        ]);
        for name in PROXY_VARS {
            child.env_remove(name);
        }
        child.env("grpc_proxy", proxy).env(CHILD, "1");
        let out = child.output().unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && stdout.contains("1 passed"),
            "child with grpc_proxy={proxy:?} failed:\n{stdout}\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

/// Run by `an_unusable_proxy_from_the_environment_is_ignored` in a child
/// process: a call over a channel whose proxy setting can't be used.
#[test]
#[ignore = "run by an_unusable_proxy_from_the_environment_is_ignored"]
fn child() {
    assert!(std::env::var(CHILD).is_ok(), "run by the parent test");
    rt::test(|| async {
        let server = start(script(|_| async { Status::ok("") }), Server::builder()).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        let stream = channel
            .call(&path("Direct"), Request::new(()), 1024)
            .await
            .expect("the call opens without the proxy");
        stream.close_send();
        while stream.message().await.expect("the call ends OK").is_some() {}
        channel.close();
        server.shutdown().await;
    });
}

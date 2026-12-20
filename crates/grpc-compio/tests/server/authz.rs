//! A server's authorization policy (gRFC A43), end to end over plaintext:
//! paths, headers, deny rules, and the status denied calls get. Principals
//! need TLS: see `tls_security.rs`. Runs on compio and on
//! compio-sim.

use crate::common;

use std::cell::Cell;
use std::rc::Rc;

use common::*;
use grpc_compio::authz::AuthorizationPolicy;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// Echoes, counting the calls its handler ran.
#[derive(Clone, Default)]
struct Svc {
    handled: Rc<Cell<u32>>,
}

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        self.handled.set(self.handled.get() + 1);
        Grpc::new(Codec::default())
            .unary(call, |req: Request<Num>| async move {
                Ok(Response::new(req.into_inner()))
            })
            .await
    }
}

const POLICY: &str = r#"{
  "name": "test",
  "deny_rules": [
    { "name": "no-secrets", "request": { "paths": ["*/Secret"] } },
    {
      "name": "no-debug",
      "request": { "headers": [{ "key": "x-debug", "values": ["*"] }] }
    }
  ],
  "allow_rules": [
    { "name": "reads", "request": { "paths": ["/test.Svc/Get*", "/test.Svc/Secret"] } },
    {
      "name": "writers",
      "request": {
        "paths": ["/test.Svc/Put"],
        "headers": [
          { "key": "x-role", "values": ["writer", "admin"] },
          { "key": "x-tenant", "values": ["acme-*"] }
        ]
      }
    }
  ]
}"#;

fn policy() -> AuthorizationPolicy {
    AuthorizationPolicy::from_json(POLICY).unwrap()
}

async fn call(
    addr: std::net::SocketAddr,
    path: &str,
    metadata: &[(&'static str, &str)],
) -> Result<i64, Status> {
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_lazy();
    let mut request = Request::new(Num { value: 7 });
    for (key, value) in metadata {
        request.metadata_mut().append(*key, value.parse().unwrap());
    }
    Client::new(channel)
        .unary(request, path, Codec::default())
        .await
        .map(|r| r.into_inner().value)
}

fn assert_denied(result: Result<i64, Status>) {
    let err = result.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied, "{err:?}");
    assert_eq!(err.message(), "unauthorized RPC request rejected");
}

#[test]
fn allowed_calls_reach_the_handler() {
    rt::test(|| async {
        let svc = Svc::default();
        let server = start(
            svc.clone(),
            Server::builder().authorization_policy(policy()),
        )
        .await;
        assert_eq!(call(server.addr, "/test.Svc/Get", &[]).await.unwrap(), 7);
        assert_eq!(call(server.addr, "/test.Svc/GetAll", &[]).await.unwrap(), 7);
        let writer = [("x-role", "writer"), ("x-tenant", "acme-eu")];
        assert_eq!(
            call(server.addr, "/test.Svc/Put", &writer).await.unwrap(),
            7
        );
        let admin = [("x-role", "admin"), ("x-tenant", "acme-us")];
        assert_eq!(call(server.addr, "/test.Svc/Put", &admin).await.unwrap(), 7);
        assert_eq!(svc.handled.get(), 4);
        server.shutdown().await;
    });
}

#[test]
fn denied_calls_never_reach_the_handler() {
    rt::test(|| async {
        let svc = Svc::default();
        let server = start(
            svc.clone(),
            Server::builder().authorization_policy(policy()),
        )
        .await;
        // No allow rule matches.
        assert_denied(call(server.addr, "/test.Svc/Delete", &[]).await);
        // Every header of a rule must match.
        assert_denied(call(server.addr, "/test.Svc/Put", &[("x-role", "writer")]).await);
        assert_denied(
            call(
                server.addr,
                "/test.Svc/Put",
                &[("x-role", "reader"), ("x-tenant", "acme-eu")],
            )
            .await,
        );
        assert_denied(
            call(
                server.addr,
                "/test.Svc/Put",
                &[("x-role", "writer"), ("x-tenant", "other")],
            )
            .await,
        );
        // Deny rules win over allow rules.
        assert_denied(call(server.addr, "/test.Svc/Secret", &[]).await);
        assert_denied(call(server.addr, "/test.Svc/Get", &[("x-debug", "1")]).await);
        assert_eq!(svc.handled.get(), 0);
        server.shutdown().await;
    });
}

#[test]
fn several_values_of_a_header_match_joined() {
    rt::test(|| async {
        let policy = AuthorizationPolicy::from_json(
            r#"{"name": "n", "allow_rules": [{"name": "r", "request": {"headers": [
                {"key": "x-tag", "values": ["a,b"]}]}}]}"#,
        )
        .unwrap();
        let server = start(
            Svc::default(),
            Server::builder().authorization_policy(policy),
        )
        .await;
        let both = [("x-tag", "a"), ("x-tag", "b")];
        assert_eq!(call(server.addr, "/test.Svc/Get", &both).await.unwrap(), 7);
        assert_denied(call(server.addr, "/test.Svc/Get", &[("x-tag", "a")]).await);
        server.shutdown().await;
    });
}

/// A denied client learns nothing about which services exist.
#[test]
fn unknown_methods_are_denied_before_they_are_looked_up() {
    rt::test(|| async {
        let server = start(
            Svc::default(),
            Server::builder().authorization_policy(policy()),
        )
        .await;
        assert_denied(call(server.addr, "/other.Svc/Delete", &[]).await);
        // An allowed path still finds no service.
        let err = call(server.addr, "/other.Svc/Secret", &[])
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);
        let open =
            AuthorizationPolicy::from_json(r#"{"name": "n", "allow_rules": [{"name": "all"}]}"#)
                .unwrap();
        let open = start(Svc::default(), Server::builder().authorization_policy(open)).await;
        let err = call(open.addr, "/other.Svc/Get", &[]).await.unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        open.shutdown().await;
        server.shutdown().await;
    });
}

/// A policy that names principals denies every plaintext call it would
/// otherwise allow only by principal.
#[test]
fn principals_never_match_plaintext() {
    rt::test(|| async {
        let policy = AuthorizationPolicy::from_json(
            r#"{"name": "n", "allow_rules": [
                {"name": "anyone", "source": {"principals": ["*", ""]}}]}"#,
        )
        .unwrap();
        let server = start(
            Svc::default(),
            Server::builder().authorization_policy(policy),
        )
        .await;
        assert_denied(call(server.addr, "/test.Svc/Get", &[]).await);
        server.shutdown().await;
    });
}

/// Records the status of every call it sees end.
#[derive(Clone, Default)]
struct Statuses(Rc<std::cell::RefCell<Vec<Code>>>);

impl CallObserver for Statuses {
    type Span = Statuses;

    fn on_start(&self, _call: &CallInfo<'_>) -> Self::Span {
        self.clone()
    }
}

impl CallSpan for Statuses {
    fn on_end(self, status: &Status, _elapsed: std::time::Duration) {
        self.0.borrow_mut().push(status.code());
    }
}

#[test]
fn the_observer_sees_denied_calls() {
    rt::test(|| async {
        let statuses = Statuses::default();
        let server = start(
            Svc::default(),
            Server::builder()
                .observer(statuses.clone())
                .authorization_policy(policy()),
        )
        .await;
        call(server.addr, "/test.Svc/Get", &[]).await.unwrap();
        call(server.addr, "/test.Svc/Delete", &[])
            .await
            .unwrap_err();
        server.shutdown().await;
        assert_eq!(*statuses.0.borrow(), [Code::Ok, Code::PermissionDenied]);
    });
}

/// Policies built in code; several on one server must all allow a call, as
/// a chain of xDS RBAC filters.
#[test]
fn chained_policies_built_in_code() {
    use grpc_compio::authz::{Cidr, HeaderMatch, Permission, Principal, Rule, StringMatch};
    rt::test(|| async {
        let loopback = Cidr::new("127.0.0.0".parse().unwrap(), 8).unwrap();
        // An ALLOW filter: only loopback peers, on the server's own port.
        let first = |port: u16| {
            AuthorizationPolicy::new("allow-local").allow_rule(
                Rule::new("local")
                    .principal(Principal::SourceIp(loopback))
                    .permission(Permission::DestinationPort(port)),
            )
        };
        // A DENY filter: no calls flagged as tests, everything else passes.
        let second = AuthorizationPolicy::new("deny-flagged")
            .deny_rule(Rule::new("flagged").principal(Principal::Any).permission(
                Permission::Header(HeaderMatch::value(
                    "x-flag",
                    StringMatch::exact("TEST").ignore_case(true),
                )),
            ))
            .allow_rule(
                Rule::new("rest")
                    .principal(Principal::Any)
                    .permission(Permission::Any),
            );
        // The server's port is only known once it listens: bind first.
        let listener = grpc_compio::server::Listener::bind(
            "127.0.0.1:0".parse().unwrap(),
            grpc_compio::server::ListenerOptions::new(),
        )
        .await
        .unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Trigger::default();
        let mut server = Server::builder()
            .authorization_policy(first(addr.port()))
            .authorization_policy(second);
        let serving = rt::spawn(
            server
                .add_service(Svc::default())
                .serve_with_listener(listener, stop.clone().wait()),
        );
        assert_eq!(call(addr, "/test.Svc/Get", &[]).await.unwrap(), 7);
        assert_denied(call(addr, "/test.Svc/Get", &[("x-flag", "test")]).await);
        assert_eq!(
            call(addr, "/test.Svc/Get", &[("x-flag", "prod")])
                .await
                .unwrap(),
            7
        );
        stop.fire();
        serving.await.unwrap().unwrap();

        // The same first policy for another port denies everything.
        let server = start(
            Svc::default(),
            Server::builder().authorization_policy(first(1)),
        )
        .await;
        assert_denied(call(server.addr, "/test.Svc/Get", &[]).await);
        server.shutdown().await;
    });
}

/// A policy that allows `path` alone.
fn allowing(path: &str) -> String {
    format!(
        r#"{{"name": "file", "allow_rules": [{{"name": "one", "request": {{"paths": ["{path}"]}}}}]}}"#
    )
}

/// A policy file of this test's own.
fn policy_file(test: &str, contents: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "grpc-compio-authz-it-{}-{test}.json",
        std::process::id()
    ));
    common::real_fs::write(&path, contents).unwrap();
    path
}

/// A watched policy file decides new calls on every server (core) that
/// serves with it; bad contents keep the last good policy; the servers
/// read the file again themselves every interval.
#[test]
fn a_watched_policy_file_changes_for_new_calls() {
    use grpc_compio::authz::PolicyFileWatcher;
    use std::time::Duration;
    rt::test(|| async {
        let interval = Duration::from_millis(100);
        let path = policy_file("swap", &allowing("/test.Svc/Get"));
        let watcher = PolicyFileWatcher::new(&path, interval).unwrap();
        let svc = Svc::default();
        let first = start(
            svc.clone(),
            Server::builder().authorization_policy_watcher(watcher.clone()),
        )
        .await;
        // As a second core: a clone of the same watcher.
        let second = start(
            svc.clone(),
            Server::builder().authorization_policy_watcher(watcher.clone()),
        )
        .await;
        for server in [&first, &second] {
            assert_eq!(call(server.addr, "/test.Svc/Get", &[]).await.unwrap(), 7);
            assert_denied(call(server.addr, "/test.Svc/Put", &[]).await);
        }

        common::real_fs::write(&path, allowing("/test.Svc/Put")).unwrap();
        watcher.reload().unwrap();
        for server in [&first, &second] {
            assert_denied(call(server.addr, "/test.Svc/Get", &[]).await);
            assert_eq!(call(server.addr, "/test.Svc/Put", &[]).await.unwrap(), 7);
        }

        // Contents that don't parse keep the last good policy, whether
        // read now or by the servers.
        common::real_fs::write(&path, r#"{"name": "broken"}"#).unwrap();
        assert!(watcher.reload().is_err());
        rt::sleep(interval * 3).await;
        for server in [&first, &second] {
            assert_denied(call(server.addr, "/test.Svc/Get", &[]).await);
            assert_eq!(call(server.addr, "/test.Svc/Put", &[]).await.unwrap(), 7);
        }

        // The servers read the file again by themselves.
        common::real_fs::write(&path, allowing("/test.Svc/Get")).unwrap();
        rt::sleep(interval * 3).await;
        for server in [&first, &second] {
            assert_eq!(call(server.addr, "/test.Svc/Get", &[]).await.unwrap(), 7);
            assert_denied(call(server.addr, "/test.Svc/Put", &[]).await);
        }
        assert_eq!(svc.handled.get(), 8);
        first.shutdown().await;
        second.shutdown().await;
        common::real_fs::remove_file(path).unwrap();
    });
}

/// Watched and fixed policies chain: a call must pass both.
#[test]
fn watched_and_fixed_policies_chain() {
    use grpc_compio::authz::PolicyFileWatcher;
    rt::test(|| async {
        let path = policy_file("chain", &allowing("/test.Svc/*"));
        let watcher = PolicyFileWatcher::new(&path, std::time::Duration::from_secs(60)).unwrap();
        let server = start(
            Svc::default(),
            Server::builder()
                .authorization_policy_watcher(watcher)
                .authorization_policy(policy()),
        )
        .await;
        assert_eq!(call(server.addr, "/test.Svc/Get", &[]).await.unwrap(), 7);
        // The file allows it; the fixed policy doesn't.
        assert_denied(call(server.addr, "/test.Svc/Delete", &[]).await);
        server.shutdown().await;
        common::real_fs::remove_file(path).unwrap();
    });
}

/// The core that reads a watched policy file stops (its runtime exits)
/// while another core still serves: that core goes on reading the file.
/// Real runtimes on two threads; the compio-sim twin follows.
#[cfg(not(compio_sim))]
#[test]
fn a_watched_policy_file_is_read_while_any_core_serves() {
    use grpc_compio::authz::PolicyFileWatcher;
    use std::sync::mpsc;
    use std::time::Duration;
    let interval = Duration::from_millis(100);
    let path = policy_file("first-core-stops", &allowing("/test.Svc/Get"));
    let watcher = PolicyFileWatcher::new(&path, interval).unwrap();

    // The first core serves first, so its runtime runs the refresh task.
    let (started, wait_started) = mpsc::channel();
    let (stop, wait_stop) = mpsc::channel::<()>();
    let first = std::thread::spawn({
        let watcher = watcher.clone();
        move || {
            rt::block_on(async move {
                let server = start(
                    Svc::default(),
                    Server::builder().authorization_policy_watcher(watcher),
                )
                .await;
                assert_eq!(call(server.addr, "/test.Svc/Get", &[]).await.unwrap(), 7);
                started.send(()).unwrap();
                wait_stop.recv().unwrap();
                server.shutdown().await;
            });
        }
    });
    wait_started.recv().unwrap();

    rt::block_on(async {
        let second = start(
            Svc::default(),
            Server::builder().authorization_policy_watcher(watcher.clone()),
        )
        .await;
        assert_eq!(call(second.addr, "/test.Svc/Get", &[]).await.unwrap(), 7);
        // The first core stops, and its runtime with it.
        stop.send(()).unwrap();
        first.join().unwrap();

        std::fs::write(&path, allowing("/test.Svc/Put")).unwrap();
        rt::sleep(interval * 3).await;
        assert_denied(call(second.addr, "/test.Svc/Get", &[]).await);
        assert_eq!(call(second.addr, "/test.Svc/Put", &[]).await.unwrap(), 7);
        std::fs::write(&path, allowing("/test.Svc/Get")).unwrap();
        rt::sleep(interval * 3).await;
        assert_eq!(watcher.policy().name(), "file");
        assert_eq!(call(second.addr, "/test.Svc/Get", &[]).await.unwrap(), 7);
        second.shutdown().await;
    });
    std::fs::remove_file(path).unwrap();
}

/// The same under compio-sim: the first core is core 1 of a two-core
/// process (`common::with_cores`), and `stop_core` drops its tasks (the
/// refresh task with them).
#[cfg(compio_sim)]
#[test]
fn a_watched_policy_file_is_read_while_any_core_serves() {
    use grpc_compio::authz::PolicyFileWatcher;
    use std::time::Duration;
    rt::test(|| async {
        common::with_cores(2, async {
            let interval = Duration::from_millis(100);
            let path = policy_file("first-core-stops", &allowing("/test.Svc/Get"));
            let watcher = PolicyFileWatcher::new(&path, interval).unwrap();

            // The first core serves first, so its runtime runs the refresh
            // task.
            let started = Rc::new(Cell::new(false));
            let first = compio_sim::process::spawn_on_core(1, {
                let watcher = watcher.clone();
                let started = started.clone();
                async move {
                    let server = start(
                        Svc::default(),
                        Server::builder().authorization_policy_watcher(watcher),
                    )
                    .await;
                    assert_eq!(call(server.addr, "/test.Svc/Get", &[]).await.unwrap(), 7);
                    started.set(true);
                    std::future::pending::<()>().await;
                    drop(server);
                }
            });
            while !started.get() {
                rt::sleep(Duration::from_millis(5)).await;
            }

            let second = start(
                Svc::default(),
                Server::builder().authorization_policy_watcher(watcher.clone()),
            )
            .await;
            assert_eq!(call(second.addr, "/test.Svc/Get", &[]).await.unwrap(), 7);
            // The first core stops, and every task on it.
            compio_sim::process::current()
                .expect("a simulated process")
                .stop_core(1);
            assert!(first.await.is_err(), "the first core's task is dropped");

            common::real_fs::write(&path, allowing("/test.Svc/Put")).unwrap();
            rt::sleep(interval * 3).await;
            assert_denied(call(second.addr, "/test.Svc/Get", &[]).await);
            assert_eq!(call(second.addr, "/test.Svc/Put", &[]).await.unwrap(), 7);
            common::real_fs::write(&path, allowing("/test.Svc/Get")).unwrap();
            rt::sleep(interval * 3).await;
            assert_eq!(watcher.policy().name(), "file");
            assert_eq!(call(second.addr, "/test.Svc/Get", &[]).await.unwrap(), 7);
            second.shutdown().await;
            common::real_fs::remove_file(path).unwrap();
        })
        .await;
    });
}

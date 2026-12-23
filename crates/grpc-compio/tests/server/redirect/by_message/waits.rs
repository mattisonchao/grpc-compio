//! A call whose router waits for its first message: what ends the wait,
//! and what never starts it.

use grpc_compio::authz::AuthorizationPolicy;
use grpc_compio::server::IncomingCall;

use super::*;

/// The gRPC status of `answer`.
fn code_of(answer: &common::Answer) -> Option<i32> {
    let status = answer.grpc().get("grpc-status")?;
    Some(status.to_str().unwrap().parse().unwrap())
}

#[test]
fn a_message_cut_off_by_the_end_of_the_request_fails_internal() {
    rt::test(|| async {
        let cluster = cluster(2, plain).await;
        let mut send = connect(cluster.addrs[0]).await;
        let (response, mut body) = send
            .send_request(request("/test.Shard/Where", &[]), false)
            .unwrap();
        let whole = framed_msg(&msg(3));
        body.send_data(whole.slice(..whole.len() - 1), true)
            .unwrap();
        let answer = read_answer(response).await;
        assert_eq!(code_of(&answer), Some(Code::Internal as i32));
        assert!(
            cluster
                .ended("/test.Shard/Where")
                .iter()
                .all(|&(_, c)| c == Code::Internal)
        );
        cluster.stop().await;
    });
}

#[test]
fn a_client_that_never_sends_holds_only_its_own_call_until_its_deadline() {
    rt::test(|| async {
        let cluster = cluster(2, plain).await;
        let mut send = connect(cluster.addrs[0]).await;
        // No message, and the request stays open.
        let (silent, _body) = send
            .send_request(
                request("/test.Shard/Where", &[("grpc-timeout", "300m")]),
                false,
            )
            .unwrap();
        // Other calls on the same connection go on meanwhile.
        for key in 0..4u64 {
            let (response, mut body) = send
                .send_request(request("/test.Shard/Where", &[]), false)
                .unwrap();
            body.send_data(framed_msg(&msg(key as i64)), true).unwrap();
            let answer = read_answer(response).await;
            assert_eq!(code_of(&answer), Some(0), "call {key} answered");
        }
        let answer = rt::timeout(Duration::from_secs(5), read_answer(silent))
            .await
            .expect("the deadline ends the wait");
        assert_eq!(code_of(&answer), Some(Code::DeadlineExceeded as i32));
        cluster.stop().await;
    });
}

#[test]
fn a_reset_while_waiting_ends_the_call_unrun() {
    rt::test(|| async {
        let cluster = cluster(2, plain).await;
        let mut send = connect(cluster.addrs[0]).await;
        let (_response, mut body) = send
            .send_request(request("/test.Shard/Where", &[]), false)
            .unwrap();
        rt::sleep(Duration::from_millis(20)).await;
        body.send_reset(h2::Reason::CANCEL);
        // The connection goes on, and the reset call never reached a handler.
        let (response, mut body) = send
            .send_request(request("/test.Shard/Where", &[]), false)
            .unwrap();
        body.send_data(framed_msg(&msg(1)), true).unwrap();
        let answer = read_answer(response).await;
        assert_eq!(code_of(&answer), Some(0));
        assert_eq!(cluster.settled("/test.Shard/Where", 1).await.len(), 1);
        cluster.stop().await;
    });
}

fn short_grace(server: Server) -> Server {
    server.shutdown_grace(Duration::from_millis(100))
}

#[test]
fn a_shutdown_ends_the_wait() {
    rt::test(|| async {
        let cluster = cluster(2, short_grace).await;
        let mut send = connect(cluster.addrs[0]).await;
        let (silent, _body) = send
            .send_request(request("/test.Shard/Where", &[]), false)
            .unwrap();
        rt::sleep(Duration::from_millis(20)).await;
        rt::timeout(Duration::from_secs(10), cluster.stop())
            .await
            .expect("the shutdown doesn't wait for the message");
        // The call ended without running: reset, or the connection closed.
        let ended = rt::timeout(Duration::from_secs(5), silent)
            .await
            .expect("the call ends");
        if let Ok(response) = ended {
            let mut body = response.into_body();
            while let Some(Ok(_)) = body.data().await {}
        }
    });
}

/// Refuses every `Sum` call.
fn no_sums(server: Server) -> Server {
    server.call_filter(|call: &IncomingCall<'_>| {
        if call.path().ends_with("/Sum") {
            Err(Status::permission_denied("no sums"))
        } else {
            Ok(())
        }
    })
}

const NO_SUMS: &str = r#"{
  "name": "no-sums",
  "deny_rules": [{ "name": "sums", "request": { "paths": ["*/Sum"] } }],
  "allow_rules": [{ "name": "rest", "request": { "paths": ["*"] } }]
}"#;

fn no_sums_policy(server: Server) -> Server {
    server.authorization_policy(AuthorizationPolicy::from_json(NO_SUMS).unwrap())
}

/// Refuses every `Sum` call in the server's check of who sends it.
fn no_sums_check(server: Server) -> Server {
    server.authenticate(grpc_compio::service::InterceptorLayer::new(
        |req: Request<()>| -> Result<Request<()>, Status> {
            match req.metadata().get("x-sum") {
                Some(_) => Ok(req),
                None => Err(Status::unauthenticated("no sums")),
            }
        },
    ))
}

#[test]
fn a_refused_call_is_answered_before_any_message() {
    rt::test(|| async {
        for (configure, code) in [
            (no_sums as fn(Server) -> Server, Code::PermissionDenied),
            (no_sums_policy, Code::PermissionDenied),
            (no_sums_check, Code::Unauthenticated),
        ] {
            let cluster = cluster(2, configure).await;
            let mut send = connect(cluster.addrs[0]).await;
            // The request stays open with no message: only a refusal that
            // reads nothing answers it.
            let (refused, _body) = send
                .send_request(request("/test.Shard/Sum", &[]), false)
                .unwrap();
            let answer = rt::timeout(Duration::from_secs(5), read_answer(refused))
                .await
                .expect("refused without waiting for the message");
            assert_eq!(code_of(&answer), Some(code as i32));
            cluster.stop().await;
        }
    });
}

/// The audit records the policy below wrote.
static AUDITS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

struct CountAudits;

impl grpc_compio::authz::AuditLogger for CountAudits {
    fn log(&self, _context: &grpc_compio::authz::AuditContext<'_>) {
        AUDITS.fetch_add(1, Ordering::SeqCst);
    }
}

const ALLOW_ALL: &str = r#"{
  "name": "all",
  "allow_rules": [{ "name": "all", "request": { "paths": ["*"] } }]
}"#;

fn audited(server: Server) -> Server {
    let policy = AuthorizationPolicy::from_json(ALLOW_ALL)
        .unwrap()
        .audit_condition(grpc_compio::authz::AuditCondition::OnAllow)
        .audit_logger(CountAudits);
    server.authorization_policy(policy)
}

#[test]
fn an_allowed_call_read_for_its_router_is_audited_once() {
    rt::test(|| async {
        let n = 2;
        let cluster = cluster(n, audited).await;
        let placement = HashPlacement::new(n);
        let c = cluster.client(0);
        for owner in 0..n {
            let key = placement.key_on(owner);
            // By header: checked once, where it runs.
            let before = AUDITS.load(Ordering::SeqCst);
            c.unary(keyed(msg(0), key), "/test.Shard/Where", Codec::default())
                .await
                .unwrap();
            assert_eq!(AUDITS.load(Ordering::SeqCst) - before, 1);
            // By message: checked once, before it is read.
            let before = AUDITS.load(Ordering::SeqCst);
            c.unary(
                Request::new(msg(key as i64)),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap();
            assert_eq!(AUDITS.load(Ordering::SeqCst) - before, 1, "owner {owner}");
        }
        c.inner().close();
        cluster.stop().await;
    });
}

fn one_call_at_a_time(server: Server) -> Server {
    server
        .load_shed(grpc_compio::server::LoadShed::new().concurrency_limit(1))
        // The call that never sends ends with the shutdown.
        .shutdown_grace(Duration::from_millis(100))
}

#[test]
fn a_read_waiting_for_its_message_counts_as_a_running_call() {
    rt::test(|| async {
        let n = 2;
        let cluster = cluster(n, one_call_at_a_time).await;
        let here = HashPlacement::new(n).key_on(0);
        let mut send = connect(cluster.addrs[0]).await;
        // A call whose message never comes takes slot 0's one place.
        let (_silent, _body) = send
            .send_request(request("/test.Shard/Where", &[]), false)
            .unwrap();
        rt::sleep(Duration::from_millis(50)).await;
        let c = cluster.client(0);
        let shed = c
            .unary(keyed(msg(0), here), "/test.Shard/Where", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(shed.code(), Code::ResourceExhausted);
        // So is a call keyed by its message: shed before it is read.
        let shed = c
            .unary(
                Request::new(msg(here as i64)),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(shed.code(), Code::ResourceExhausted);
        c.inner().close();
        cluster.stop().await;
    });
}

fn one_call_and_a_short_wait(server: Server) -> Server {
    server
        .load_shed(grpc_compio::server::LoadShed::new().concurrency_limit(1))
        .handshake_timeout(Duration::from_millis(200))
}

#[test]
fn a_read_without_a_deadline_gives_its_place_back_in_time() {
    rt::test(|| async {
        let n = 2;
        let cluster = cluster(n, one_call_and_a_short_wait).await;
        let here = HashPlacement::new(n).key_on(0);
        let mut send = connect(cluster.addrs[0]).await;
        // No deadline and no message: the read waits the server's handshake
        // timeout, then gives up and frees the slot's one place.
        let (silent, _body) = send
            .send_request(request("/test.Shard/Where", &[]), false)
            .unwrap();
        let answer = rt::timeout(Duration::from_secs(5), read_answer(silent))
            .await
            .expect("the server gives up on the message");
        assert_eq!(code_of(&answer), Some(Code::Cancelled as i32));
        let c = cluster.client(0);
        let reply = c
            .unary(keyed(msg(0), here), "/test.Shard/Where", Codec::default())
            .await
            .unwrap();
        assert_from(&reply.into_inner().text, 0);
        c.inner().close();
        cluster.stop().await;
    });
}

fn no_handshake_limit(server: Server) -> Server {
    server.handshake_timeout(Duration::MAX)
}

#[test]
fn a_read_may_wait_as_long_as_the_server_lets_it() {
    rt::test(|| async {
        let cluster = cluster(2, no_handshake_limit).await;
        let mut send = connect(cluster.addrs[0]).await;
        // No deadline, and the server waits without bound: the message that
        // comes later is read, and the call served.
        let (response, mut body) = send
            .send_request(request("/test.Shard/Where", &[]), false)
            .unwrap();
        rt::sleep(Duration::from_millis(50)).await;
        body.send_data(framed_msg(&msg(1)), true).unwrap();
        let answer = rt::timeout(Duration::from_secs(5), read_answer(response))
            .await
            .expect("the call is served");
        assert_eq!(code_of(&answer), Some(0));
        cluster.stop().await;
    });
}

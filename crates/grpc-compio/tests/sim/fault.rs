//! `rt::sim::fault`: RPC-level faults at the client's and the server's
//! sites, by rule, replayed from the seed.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::Channel;
use grpc_compio::rt::sim::fault::{self, Fault, FaultError, Rule, Site};
use grpc_compio::rt::sim::{Cluster, NodeCx};
use grpc_compio::rt::{self};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Code, Request, Response, Status};

use crate::cluster::{Ask, ServerCodec, Who, ask, router, who};

const PATH: &str = "/test.Who/Who";

/// Answers as `WhoService` does, and counts the calls its handler runs.
struct Counted(Rc<Cell<u32>>);

impl NamedService for Counted {
    const NAME: &'static str = "test.Who";
}

impl Service for Counted {
    async fn call(&self, call: Call) -> Status {
        self.0.set(self.0.get() + 1);
        Grpc::new(ServerCodec::default())
            .unary(call, |request: Request<Ask>| async move {
                rt::sleep(Duration::from_millis(request.get_ref().sleep_ms)).await;
                Ok(Response::new(Who::default()))
            })
            .await
    }
}

/// A one-node cluster whose handler counts its calls, and a channel to it.
async fn counted() -> (Cluster, Channel, Rc<Cell<u32>>) {
    let calls = Rc::new(Cell::new(0));
    let cluster = Cluster::builder()
        .nodes(1)
        .start({
            let calls = calls.clone();
            move |_: NodeCx| {
                let calls = calls.clone();
                async move { Server::builder().add_service(Counted(calls)) }
            }
        })
        .await
        .unwrap();
    let channel = cluster[0].channel();
    (cluster, channel, calls)
}

fn status(message: &str) -> Fault {
    Fault::Status(Status::unavailable(message))
}

#[test]
fn a_server_call_rule_answers_with_its_status() {
    rt::test(|| async {
        let (_cluster, channel, calls) = counted().await;
        let rule = Rule::new(Site::ServerCall, status("injected"))
            .method(PATH)
            .times(1);
        fault::inject(rule).unwrap();
        let failed = who(&channel).await.unwrap_err();
        assert_eq!(failed.code(), Code::Unavailable);
        assert_eq!(failed.message(), "injected");
        assert_eq!(calls.get(), 0, "the handler never ran");
        // Once only.
        who(&channel).await.unwrap();
        assert_eq!(calls.get(), 1);
    });
}

#[test]
fn rules_match_their_method_and_machine_after_the_first_matches() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(2).start(router).await.unwrap();
        let (zero, one) = (cluster[0].channel(), cluster[1].channel());
        // Another method never matches.
        let other = fault::inject(
            Rule::new(Site::ServerCall, status("other"))
                .method("/x.Y/Z")
                .on(cluster[0].clone()),
        )
        .unwrap();
        let id = fault::inject(
            Rule::new(Site::ServerCall, status("node 1"))
                .on(&cluster[1])
                .after(1),
        )
        .unwrap();
        assert_ne!(id, other);
        who(&one).await.unwrap();
        for _ in 0..3 {
            who(&zero).await.unwrap();
            assert_eq!(who(&one).await.unwrap_err().message(), "node 1");
        }
        assert!(fault::remove(id));
        assert!(!fault::remove(id));
        who(&one).await.unwrap();
    });
}

#[test]
fn a_server_call_delay_holds_the_handler() {
    rt::test(|| async {
        let (_cluster, channel, _) = counted().await;
        who(&channel).await.unwrap();
        fault::inject(Rule::new(Site::ServerCall, Fault::Delay(Duration::from_secs(2))).times(2))
            .unwrap();
        let start = rt::now();
        who(&channel).await.unwrap();
        assert!(rt::now() - start >= Duration::from_secs(2));
        let late = ask(&channel, 0, Duration::from_secs(1)).await.unwrap_err();
        assert_eq!(late.code(), Code::DeadlineExceeded);
    });
}

#[test]
fn a_server_call_reset_resets_the_stream() {
    rt::test(|| async {
        let (_cluster, channel, calls) = counted().await;
        // CANCEL, then INTERNAL_ERROR.
        fault::inject(Rule::new(Site::ServerCall, Fault::Reset(8)).times(1)).unwrap();
        fault::inject(Rule::new(Site::ServerCall, Fault::Reset(2)).times(1)).unwrap();
        assert_eq!(who(&channel).await.unwrap_err().code(), Code::Cancelled);
        assert_eq!(who(&channel).await.unwrap_err().code(), Code::Internal);
        assert_eq!(calls.get(), 0);
        who(&channel).await.unwrap();
    });
}

#[test]
fn a_server_call_stall_holds_the_call_until_its_deadline() {
    rt::test(|| async {
        let (_cluster, channel, calls) = counted().await;
        fault::inject(Rule::new(Site::ServerCall, Fault::Stall).times(1)).unwrap();
        let start = rt::now();
        let stalled = ask(&channel, 0, Duration::from_secs(3)).await.unwrap_err();
        assert_eq!(stalled.code(), Code::DeadlineExceeded);
        assert!(rt::now() - start >= Duration::from_secs(3));
        assert_eq!(calls.get(), 0);
        who(&channel).await.unwrap();
    });
}

#[test]
fn a_stall_without_a_deadline_keeps_the_call_open() {
    rt::test(|| async {
        let (_cluster, channel, _) = counted().await;
        fault::inject(Rule::new(Site::ServerCall, Fault::Stall).times(1)).unwrap();
        // No deadline on the call: the test gives up waiting instead.
        let call = async {
            let request = Request::new(Ask { sleep_ms: 0 });
            grpc_compio::client::Grpc::new(channel.clone())
                .unary(request, PATH, crate::cluster::ClientCodec::default())
                .await
        };
        assert!(rt::timeout(Duration::from_secs(60), call).await.is_err());
    });
}

#[test]
fn server_message_rules_fail_or_reset_the_call() {
    rt::test(|| async {
        let (_cluster, channel, calls) = counted().await;
        let denied = Fault::Status(Status::permission_denied("no"));
        fault::inject(Rule::new(Site::ServerMessage, denied).method(PATH).times(1)).unwrap();
        fault::inject(Rule::new(Site::ServerMessage, Fault::Reset(8)).times(1)).unwrap();
        assert_eq!(
            who(&channel).await.unwrap_err().code(),
            Code::PermissionDenied
        );
        assert_eq!(who(&channel).await.unwrap_err().code(), Code::Cancelled);
        // The handler ran, and failed reading its message.
        assert_eq!(calls.get(), 2);
        who(&channel).await.unwrap();
    });
}

#[test]
fn a_client_call_rule_fails_before_reaching_any_server() {
    rt::test(|| async {
        let (_cluster, channel, calls) = counted().await;
        fault::inject(
            Rule::new(Site::ClientCall, status("never sent"))
                .method(PATH)
                .times(1),
        )
        .unwrap();
        fault::inject(Rule::new(Site::ClientCall, Fault::Delay(Duration::from_secs(1))).times(1))
            .unwrap();
        fault::inject(Rule::new(Site::ClientCall, Fault::Stall).times(1)).unwrap();
        assert_eq!(who(&channel).await.unwrap_err().message(), "never sent");
        assert_eq!(calls.get(), 0);

        let start = rt::now();
        who(&channel).await.unwrap();
        assert!(rt::now() - start >= Duration::from_secs(1));

        let stalled = ask(&channel, 0, Duration::from_secs(2)).await.unwrap_err();
        assert_eq!(stalled.code(), Code::DeadlineExceeded);
        assert_eq!(calls.get(), 1);
    });
}

#[test]
fn client_message_rules_fail_or_delay_the_request() {
    rt::test(|| async {
        let (_cluster, channel, calls) = counted().await;
        who(&channel).await.unwrap();
        fault::inject(
            Rule::new(Site::ClientMessage, status("dropped"))
                .method(PATH)
                .times(1),
        )
        .unwrap();
        fault::inject(
            Rule::new(Site::ClientMessage, Fault::Delay(Duration::from_secs(1))).times(1),
        )
        .unwrap();
        assert_eq!(who(&channel).await.unwrap_err().message(), "dropped");
        let start = rt::now();
        who(&channel).await.unwrap();
        assert!(rt::now() - start >= Duration::from_secs(1));
        // The dropped message's call may have reached the server first, as
        // the seed has it: its handler then ran and got no message.
        assert!((2..=3).contains(&calls.get()), "{} calls", calls.get());
    });
}

#[test]
fn server_connection_rules_close_delay_or_send_goaway() {
    rt::test(|| async {
        let (_cluster, channel, _) = counted().await;
        // Closed at once, then told to go away: calls fail or reconnect.
        fault::inject(Rule::new(Site::ServerConnection, Fault::Reset(0)).times(1)).unwrap();
        fault::inject(Rule::new(Site::ServerConnection, Fault::GoAway).times(1)).unwrap();
        fault::inject(
            Rule::new(Site::ServerConnection, Fault::Delay(Duration::from_secs(1))).times(1),
        )
        .unwrap();
        let mut failed = 0;
        let answered = rt::timeout(Duration::from_secs(120), async {
            loop {
                match who(&channel).await {
                    Ok(_) => return,
                    Err(_) => failed += 1,
                }
                rt::sleep(Duration::from_millis(100)).await;
            }
        })
        .await;
        assert!(answered.is_ok());
        assert!(failed >= 1, "the closed connection failed no call");
    });
}

#[test]
fn a_stalled_connection_never_serves() {
    rt::test(|| async {
        let (_cluster, channel, calls) = counted().await;
        fault::inject(Rule::new(Site::ServerConnection, Fault::Stall)).unwrap();
        let stalled = ask(&channel, 0, Duration::from_secs(2)).await.unwrap_err();
        assert_eq!(stalled.code(), Code::DeadlineExceeded);
        assert_eq!(calls.get(), 0);
    });
}

#[test]
fn a_probability_fires_some_matches_from_the_seed() {
    rt::test(|| async {
        let (_cluster, channel, _) = counted().await;
        fault::inject(Rule::new(Site::ClientCall, status("maybe")).probability(0.5)).unwrap();
        let mut failed = 0;
        for _ in 0..100 {
            if who(&channel).await.is_err() {
                failed += 1;
            }
        }
        assert!((20..=80).contains(&failed), "{failed} of 100 failed");
    });
}

#[test]
fn chaos_breaks_some_calls_and_lets_others_through() {
    rt::test(|| async {
        let (_cluster, channel, _) = counted().await;
        let ids = fault::chaos(0.3).unwrap();
        assert_eq!(ids.len(), Site::RPC.len());
        let (mut ok, mut failed) = (0, 0);
        // A second apart: a call made while the channel backs off after a
        // broken connection fails at once, so calls close together could all
        // land in one backoff.
        for _ in 0..60 {
            rt::sleep(Duration::from_secs(1)).await;
            match ask(&channel, 0, Duration::from_secs(5)).await {
                Ok(_) => ok += 1,
                Err(_) => failed += 1,
            }
        }
        assert!(ok > 0 && failed > 0, "{ok} answered, {failed} failed");
        fault::clear();
        rt::sleep(Duration::from_secs(30)).await;
        let healed = rt::timeout(Duration::from_secs(60), async {
            while who(&channel).await.is_err() {
                rt::sleep(Duration::from_millis(100)).await;
            }
        });
        assert!(healed.await.is_ok());
    });
}

#[test]
fn clear_removes_every_rule() {
    rt::test(|| async {
        let (_cluster, channel, _) = counted().await;
        fault::inject(Rule::new(Site::ServerCall, status("a"))).unwrap();
        fault::inject(Rule::new(Site::ClientCall, status("b"))).unwrap();
        assert!(who(&channel).await.is_err());
        fault::clear();
        who(&channel).await.unwrap();
    });
}

#[test]
fn rules_a_site_cant_take_are_errors() {
    rt::test(|| async {
        let error = fault::inject(Rule::new(Site::ClientCall, Fault::GoAway)).unwrap_err();
        assert!(matches!(
            error,
            FaultError::Unsupported {
                site: Site::ClientCall,
                fault: "GoAway"
            }
        ));
        assert_eq!(error.to_string(), "grpc.client.call can't inject GoAway");
        for (site, fault) in [
            (Site::ClientCall, Fault::Reset(8)),
            (Site::ClientMessage, Fault::Stall),
            (Site::ServerMessage, Fault::Delay(Duration::ZERO)),
            (Site::ServerCall, Fault::GoAway),
            (Site::ServerConnection, Fault::Status(Status::ok(""))),
        ] {
            let error = fault::inject(Rule::new(site, fault)).unwrap_err();
            assert!(matches!(error, FaultError::Unsupported { .. }), "{error}");
        }
        let error = fault::inject(Rule::new(Site::ServerConnection, Fault::GoAway).method(PATH))
            .unwrap_err();
        assert!(
            matches!(error, FaultError::NoMethod(Site::ServerConnection)),
            "{error}"
        );
        let error =
            fault::inject(Rule::new(Site::ServerCall, Fault::Stall).probability(1.5)).unwrap_err();
        assert!(
            matches!(error, FaultError::Probability(p) if p == 1.5),
            "{error}"
        );
        assert!(matches!(
            fault::chaos(-1.0).unwrap_err(),
            FaultError::Probability(_)
        ));
        // Cleared rules can't be removed again.
        let id = fault::inject(Rule::new(Site::ServerCall, Fault::Stall)).unwrap();
        fault::clear();
        assert!(!fault::remove(id));
        // That rule's site must still be reached: one call does.
        let (_cluster, channel, _) = counted().await;
        who(&channel).await.unwrap();
    });
}

#[test]
fn sites_have_stable_names() {
    let names: Vec<_> = Site::ALL.iter().map(|site| site.name()).collect();
    assert_eq!(
        names,
        [
            "grpc.client.call",
            "grpc.client.message",
            "grpc.server.call",
            "grpc.server.message",
            "grpc.server.connection",
            "grpc.client.connect",
            "grpc.server.accept",
            "grpc.transport.read",
            "grpc.transport.write",
            "grpc.timer",
            "grpc.tls.handshake",
            "grpc.client.stream",
            "grpc.client.pick",
            "grpc.client.attempt",
            "grpc.xds.update",
            "grpc.server.shutdown",
        ]
    );
    assert_eq!(Site::RPC, Site::ALL[..5]);
    assert_eq!(Site::ServerCall.to_string(), "grpc.server.call");
    for site in Site::ALL {
        assert_eq!(site.name().parse::<Site>().unwrap(), site);
    }
    let unknown = "grpc.nowhere".parse::<Site>().unwrap_err();
    assert!(matches!(&unknown, FaultError::UnknownSite(name) if name == "grpc.nowhere"));
    assert_eq!(
        unknown.to_string(),
        "no RPC fault site is named \"grpc.nowhere\""
    );
    // Outside a simulation nothing is injected.
    assert!(matches!(
        fault::inject(Rule::new(Site::ServerCall, Fault::Stall)).unwrap_err(),
        FaultError::NotSimulated
    ));
    assert!(matches!(
        fault::chaos(0.1).unwrap_err(),
        FaultError::NotSimulated
    ));
    assert!(!fault::remove(first_id()));
    fault::clear();
}

/// A rule id from a simulation that has ended.
fn first_id() -> fault::RuleId {
    let mut sim = compio_sim::Builder::new().seed(1).build().unwrap();
    let id = sim
        .block_on(async {
            compio_sim::buggify::allow_unreached();
            fault::inject(Rule::new(Site::ServerCall, Fault::Stall)).unwrap()
        })
        .unwrap();
    sim.check_forced().unwrap();
    id
}

/// A rule whose site the run never reaches fails it, as a forced compio-sim
/// failpoint does; rules last one simulation only.
#[test]
fn rules_belong_to_one_simulation() {
    let mut sim = compio_sim::Builder::new().seed(1).build().unwrap();
    let id = sim
        .block_on(async { fault::inject(Rule::new(Site::ServerConnection, Fault::Stall)).unwrap() })
        .unwrap();
    let unreached = sim.check_forced().unwrap_err();
    assert!(
        unreached.to_string().contains("grpc.server.connection"),
        "{unreached}"
    );
    drop(sim);

    // A new simulation on the same thread starts without rules.
    let mut sim = compio_sim::Builder::new().seed(1).build().unwrap();
    sim.block_on(async { assert!(!fault::remove(id)) }).unwrap();
    sim.check_forced().unwrap();
}

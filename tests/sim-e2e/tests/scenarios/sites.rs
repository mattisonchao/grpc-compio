//! `rt::sim::fault`'s transport and policy sites (#115): one forcing test
//! per site, each checking what the fault does to calls, and that the
//! channel or server recovers.

use std::cell::Cell;
use std::io::ErrorKind;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::rt::sim::fault::{self, Fault, FaultError, Rule, Site, SiteStats};
use grpc_compio::rt::sim::timing::{self, AttemptKind};
use grpc_compio::rt::sim::{Cluster, NodeCx};
use grpc_compio::rt::{self};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Code, Request, Response, Status};

use crate::certs::Pki;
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

/// A one-node cluster whose handler counts its calls.
async fn counted() -> (Cluster, Rc<Cell<u32>>) {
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
    (cluster, calls)
}

/// Calls until one succeeds, a second apart, for up to a minute: the
/// channel recovers from the fault on its own.
async fn recovers(channel: &Channel) {
    for _ in 0..60 {
        if who(channel).await.is_ok() {
            return;
        }
        rt::sleep(Duration::from_secs(1)).await;
    }
    panic!("the channel never recovered");
}

/// The counts of `site` so far.
fn stats(site: Site) -> SiteStats {
    fault::stats()
        .into_iter()
        .find(|s| s.site == site)
        .expect("the site has rules")
}

fn io(kind: ErrorKind) -> Fault {
    Fault::Io(kind)
}

#[test]
fn a_failed_dial_is_unavailable_and_the_channel_reconnects() {
    rt::test(|| async {
        let (cluster, calls) = counted().await;
        fault::inject(Rule::new(Site::ClientConnect, io(ErrorKind::ConnectionRefused)).times(1))
            .unwrap();
        let channel = cluster[0].channel();
        let failed = who(&channel).await.unwrap_err();
        assert_eq!(failed.code(), Code::Unavailable);
        assert!(failed.message().contains("injected"), "{failed:?}");
        assert_eq!(calls.get(), 0);
        recovers(&channel).await;
        let counts = stats(Site::ClientConnect);
        assert_eq!(counts.fired, 1);
        assert!(counts.reached >= 2);
    });
}

#[test]
fn a_slow_or_stalled_dial_holds_the_call() {
    rt::test(|| async {
        let (cluster, _) = counted().await;
        fault::inject(
            Rule::new(Site::ClientConnect, Fault::Delay(Duration::from_secs(2))).times(1),
        )
        .unwrap();
        let start = rt::now();
        who(&cluster[0].channel()).await.unwrap();
        assert!(rt::now() - start >= Duration::from_secs(2));

        fault::inject(Rule::new(Site::ClientConnect, Fault::Stall).times(1)).unwrap();
        let stalled = ask(&cluster[0].channel(), 0, Duration::from_secs(1))
            .await
            .unwrap_err();
        assert_eq!(stalled.code(), Code::DeadlineExceeded);
    });
}

#[test]
fn a_temporary_accept_failure_keeps_the_server_accepting() {
    rt::test(|| async {
        // Before the server starts: its first accepts fail, and it backs
        // off between them.
        fault::inject(Rule::new(Site::ServerAccept, io(ErrorKind::ConnectionAborted)).times(3))
            .unwrap();
        let (cluster, calls) = counted().await;
        who(&cluster[0].channel()).await.unwrap();
        assert_eq!(calls.get(), 1);
        assert_eq!(stats(Site::ServerAccept).fired, 3);
    });
}

/// A connection reset while it waited to be accepted: Linux still hands it
/// over, and asking it for its peer fails with `ENOTCONN`. That one
/// connection is dropped; the server goes on serving the others.
#[test]
fn a_connection_reset_before_it_is_accepted_keeps_the_server_accepting() {
    rt::test(|| async {
        fault::inject(Rule::new(Site::ServerAccept, io(ErrorKind::NotConnected)).times(3)).unwrap();
        let (cluster, calls) = counted().await;
        who(&cluster[0].channel()).await.unwrap();
        assert_eq!(calls.get(), 1);
        assert_eq!(stats(Site::ServerAccept).fired, 3);
    });
}

#[test]
fn a_fatal_accept_failure_ends_serve_with_the_error() {
    rt::test(|| async {
        fault::inject(Rule::new(Site::ServerAccept, io(ErrorKind::PermissionDenied)).times(1))
            .unwrap();
        let served = Server::builder()
            .listen("127.0.0.1:50051".parse().unwrap())
            .add_service(Counted(Rc::default()))
            .serve()
            .await;
        let error = format!("{:?}", served.unwrap_err());
        assert!(error.contains("injected"), "{error}");
    });
}

#[test]
fn a_reset_read_fails_the_calls_and_the_channel_reconnects() {
    rt::test(|| async {
        let (cluster, _) = counted().await;
        let channel = cluster[0].channel();
        who(&channel).await.unwrap();
        // The server's next read fails: the connection is gone.
        fault::inject(
            Rule::new(Site::Read, io(ErrorKind::ConnectionReset))
                .on(&cluster[0])
                .times(1),
        )
        .unwrap();
        let failed = who(&channel).await.unwrap_err();
        assert_eq!(failed.code(), Code::Unavailable, "{failed:?}");
        recovers(&channel).await;
    });
}

#[test]
fn a_reset_write_fails_the_calls_and_the_channel_reconnects() {
    rt::test(|| async {
        let (cluster, _) = counted().await;
        let channel = cluster[0].channel();
        who(&channel).await.unwrap();
        // The next write, the client's request, fails.
        fault::inject(Rule::new(Site::Write, io(ErrorKind::BrokenPipe)).times(1)).unwrap();
        let failed = who(&channel).await.unwrap_err();
        assert_eq!(failed.code(), Code::Unavailable, "{failed:?}");
        recovers(&channel).await;
    });
}

#[test]
fn one_byte_reads_and_writes_change_nothing_for_the_calls() {
    rt::test(|| async {
        let (cluster, calls) = counted().await;
        fault::inject(Rule::new(Site::Read, Fault::Short)).unwrap();
        fault::inject(Rule::new(Site::Write, Fault::Short)).unwrap();
        let channel = cluster[0].channel();
        for _ in 0..5 {
            who(&channel).await.unwrap();
        }
        assert_eq!(calls.get(), 5);
        assert!(stats(Site::Read).fired > 100);
        assert!(stats(Site::Write).fired > 100);
    });
}

#[test]
fn late_timers_end_a_call_past_its_deadline() {
    rt::test(|| async {
        let (cluster, _) = counted().await;
        let channel = cluster[0].channel();
        who(&channel).await.unwrap();
        fault::inject(Rule::new(
            Site::Timer,
            Fault::Delay(Duration::from_millis(500)),
        ))
        .unwrap();
        let start = rt::now();
        let late = ask(&channel, 10_000, Duration::from_secs(1))
            .await
            .unwrap_err();
        assert_eq!(late.code(), Code::DeadlineExceeded);
        assert!(rt::now() - start >= Duration::from_millis(1_500));
        assert!(stats(Site::Timer).fired > 0);
    });
}

/// A one-node cluster serving over TLS, and a channel that trusts it.
async fn tls_cluster(pki: &Rc<Pki>) -> (Cluster, Channel) {
    let cluster = Cluster::builder()
        .nodes(1)
        .start({
            let pki = pki.clone();
            move |node: NodeCx| {
                let tls = pki.server();
                async move {
                    Server::builder()
                        .tls_config(tls)
                        .unwrap()
                        .add_service(crate::cluster::who_service(&node))
                }
            }
        })
        .await
        .unwrap();
    let channel = Endpoint::from_shared(format!("https://{}", cluster[0].addr()))
        .unwrap()
        .tls_config(pki.client().domain_name("localhost"))
        .unwrap()
        .connect_lazy();
    (cluster, channel)
}

#[test]
fn a_failed_client_handshake_is_unavailable_then_retried() {
    rt::test(|| async {
        let pki = Rc::new(Pki::new());
        let (_cluster, channel) = tls_cluster(&pki).await;
        fault::inject(
            // The first handshake to start fails, the client's or the
            // server's: either way the dial fails.
            Rule::new(Site::TlsHandshake, io(ErrorKind::ConnectionReset)).times(1),
        )
        .unwrap();
        let failed = who(&channel).await.unwrap_err();
        assert_eq!(failed.code(), Code::Unavailable, "{failed:?}");
        recovers(&channel).await;
    });
}

#[test]
fn a_stalled_server_handshake_times_out() {
    rt::test(|| async {
        let pki = Rc::new(Pki::new());
        let (cluster, channel) = tls_cluster(&pki).await;
        fault::inject(
            Rule::new(Site::TlsHandshake, Fault::Stall)
                .on(&cluster[0])
                .times(1),
        )
        .unwrap();
        let start = rt::now();
        let failed = ask(&channel, 0, Duration::from_secs(60)).await.unwrap_err();
        assert_eq!(failed.code(), Code::Unavailable, "{failed:?}");
        // The server's handshake timeout (10 s by default) closed it.
        assert!(rt::now() - start >= Duration::from_secs(10));
        recovers(&channel).await;
    });
}

#[test]
fn a_reset_response_stream_ends_the_call_with_the_codes_status() {
    rt::test(|| async {
        let (cluster, calls) = counted().await;
        let channel = cluster[0].channel();
        for (code, want) in [
            (8, Code::Cancelled),
            (2, Code::Internal),
            // The server saw it: never a transparent retry.
            (7, Code::Unavailable),
        ] {
            fault::inject(
                Rule::new(Site::ClientStream, Fault::Reset(code))
                    .method(PATH)
                    .times(1),
            )
            .unwrap();
            let failed = who(&channel).await.unwrap_err();
            assert_eq!(failed.code(), want, "{failed:?}");
        }
        assert_eq!(calls.get(), 3, "every call reached the handler");
        who(&channel).await.unwrap();
    });
}

#[test]
fn a_goaway_seen_by_the_client_moves_new_calls_to_a_new_connection() {
    rt::test(|| async {
        let (cluster, _) = counted().await;
        // Counts the connections the server accepts.
        fault::inject(Rule::new(Site::ServerConnection, Fault::Delay(Duration::ZERO)).times(0))
            .unwrap();
        let channel = cluster[0].channel();
        who(&channel).await.unwrap();
        who(&channel).await.unwrap();
        assert_eq!(stats(Site::ServerConnection).reached, 1);
        fault::inject(Rule::new(Site::ClientStream, Fault::GoAway).times(1)).unwrap();
        // The call goes on.
        who(&channel).await.unwrap();
        who(&channel).await.unwrap();
        assert_eq!(stats(Site::ServerConnection).reached, 2);
    });
}

#[test]
fn a_failed_pick_fails_a_fail_fast_call_before_any_server() {
    rt::test(|| async {
        let (cluster, calls) = counted().await;
        let channel = cluster[0].channel();
        fault::inject(
            Rule::new(
                Site::ClientPick,
                Fault::Status(Status::unavailable("no pick")),
            )
            .method(PATH)
            .times(1),
        )
        .unwrap();
        let failed = who(&channel).await.unwrap_err();
        assert_eq!(failed.code(), Code::Unavailable);
        assert_eq!(failed.message(), "no pick");
        assert_eq!(calls.get(), 0);
        who(&channel).await.unwrap();
        assert_eq!(calls.get(), 1);
    });
}

/// A channel to `cluster[0]` with `policy` for test.Who.
fn with_policy(cluster: &Cluster, policy: &str) -> Channel {
    let config =
        format!(r#"{{"methodConfig": [{{"name": [{{"service": "test.Who"}}], {policy}}}]}}"#)
            .parse::<ServiceConfig>()
            .unwrap();
    Endpoint::try_from(cluster[0].uri())
        .unwrap()
        .service_config(config)
        .connect_lazy()
}

#[test]
fn a_failed_retry_attempt_is_retried_again() {
    rt::test(|| async {
        let (cluster, calls) = counted().await;
        let channel = with_policy(
            &cluster,
            r#""retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.1s",
                "maxBackoff": "1s", "backoffMultiplier": 2,
                "retryableStatusCodes": ["UNAVAILABLE"]}"#,
        );
        who(&channel).await.unwrap();
        let recording = timing::record();
        let unavailable = || Fault::Status(Status::unavailable("again"));
        fault::inject(Rule::new(Site::ServerCall, unavailable()).times(1)).unwrap();
        fault::inject(Rule::new(Site::ClientAttempt, unavailable()).times(1)).unwrap();
        who(&channel).await.unwrap();
        let kinds: Vec<_> = recording.attempts(PATH).iter().map(|a| a.kind).collect();
        assert_eq!(
            kinds,
            [AttemptKind::First, AttemptKind::Retry, AttemptKind::Retry]
        );
        // The second attempt never reached the server.
        let previous: Vec<_> = recording
            .arrivals(PATH)
            .iter()
            .map(|a| a.previous)
            .collect();
        assert_eq!(previous, [0, 2]);
        assert_eq!(calls.get(), 2);
    });
}

#[test]
fn a_slow_hedge_loses_to_the_first_attempt() {
    rt::test(|| async {
        let (cluster, _) = counted().await;
        let channel = with_policy(
            &cluster,
            r#""hedgingPolicy": {"maxAttempts": 2, "hedgingDelay": "0.5s",
                "nonFatalStatusCodes": ["UNAVAILABLE"]}"#,
        );
        who(&channel).await.unwrap();
        let recording = timing::record();
        fault::inject(
            Rule::new(Site::ClientAttempt, Fault::Delay(Duration::from_secs(5))).times(1),
        )
        .unwrap();
        ask(&channel, 1_000, Duration::from_secs(30)).await.unwrap();
        let attempts = recording.attempts(PATH);
        let kinds: Vec<_> = attempts.iter().map(|a| a.kind).collect();
        assert_eq!(kinds, [AttemptKind::First, AttemptKind::Hedge]);
        let codes: Vec<_> = attempts
            .iter()
            .map(|a| a.status.as_ref().unwrap().code())
            .collect();
        assert_eq!(codes, [Code::Ok, Code::Cancelled]);
        // The hedge never reached the server.
        assert_eq!(recording.arrivals(PATH).len(), 1);
    });
}

#[test]
fn an_abrupt_shutdown_fails_the_calls_in_flight() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(1).start(router).await.unwrap();
        let channel = cluster[0].channel();
        who(&channel).await.unwrap();
        fault::inject(Rule::new(Site::ServerShutdown, Fault::Reset(0)).on(&cluster[0])).unwrap();
        let slow = rt::spawn({
            let channel = channel.clone();
            async move { ask(&channel, 3_000, Duration::from_secs(30)).await }
        });
        rt::sleep(Duration::from_millis(100)).await;
        let start = rt::now();
        let node = cluster[0].clone();
        let shutdown = rt::spawn(async move { node.shutdown(Duration::from_secs(10)).await });
        let failed = slow.await.unwrap().unwrap_err();
        assert_eq!(failed.code(), Code::Unavailable, "{failed:?}");
        assert!(rt::now() - start < Duration::from_secs(3));
        shutdown.await.unwrap().unwrap();
    });
}

#[test]
fn chaos_on_chosen_sites_fires_there_only() {
    rt::test(|| async {
        let (cluster, _) = counted().await;
        let channel = cluster[0].channel();
        let ids = fault::chaos_on([Site::ClientPick, Site::Timer], 0.3).unwrap();
        assert_eq!(ids.len(), 2);
        let mut ok = 0;
        for _ in 0..20 {
            if ask(&channel, 0, Duration::from_secs(5)).await.is_ok() {
                ok += 1;
            }
        }
        assert!(ok > 0);
        let sites: Vec<_> = fault::stats().iter().map(|s| s.site).collect();
        assert_eq!(sites, [Site::Timer, Site::ClientPick]);
        assert!(matches!(
            fault::chaos_on([Site::Read], 2.0).unwrap_err(),
            FaultError::Probability(_)
        ));
        fault::clear();
        recovers(&channel).await;
    });
}

#[test]
fn transport_sites_take_only_their_faults() {
    rt::test(|| async {
        for (site, fault) in [
            (Site::ClientConnect, Fault::Short),
            (Site::ServerAccept, Fault::Stall),
            (Site::Read, Fault::Delay(Duration::ZERO)),
            (Site::Timer, Fault::Stall),
            (Site::TlsHandshake, Fault::GoAway),
            (Site::ClientStream, Fault::Status(Status::ok(""))),
            (Site::ClientPick, Fault::Delay(Duration::ZERO)),
            (Site::ClientAttempt, Fault::Reset(7)),
            (Site::XdsUpdate, Fault::Stall),
            (Site::ServerShutdown, Fault::Delay(Duration::ZERO)),
            (Site::ClientCall, Fault::Io(ErrorKind::Other)),
        ] {
            let error = fault::inject(Rule::new(site, fault)).unwrap_err();
            assert!(matches!(error, FaultError::Unsupported { .. }), "{error}");
        }
        for site in [
            Site::ClientConnect,
            Site::ServerAccept,
            Site::Read,
            Site::Write,
            Site::Timer,
            Site::TlsHandshake,
            Site::XdsUpdate,
            Site::ServerShutdown,
        ] {
            let error = fault::inject(Rule::new(site, Fault::Io(ErrorKind::Other)).method(PATH))
                .unwrap_err();
            assert!(
                matches!(
                    error,
                    FaultError::NoMethod(_) | FaultError::Unsupported { .. }
                ),
                "{error}"
            );
        }
        assert!(fault::stats().is_empty());
    });
}

#[test]
fn http3_response_streams_take_resets_and_goaways_too() {
    rt::test(|| async {
        let pki = Pki::new();
        let calls = Rc::new(Cell::new(0));
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = socket.local_addr().unwrap();
        let router = Server::builder()
            .http3_socket(socket)
            .tls_config(pki.server())
            .unwrap()
            .add_service(Counted(calls.clone()));
        let _serving = rt::spawn(router.serve());
        let channel = Endpoint::from_shared(format!("https://{addr}"))
            .unwrap()
            .http3(true)
            .tls_config(pki.client())
            .unwrap()
            .connect_lazy();
        who(&channel).await.unwrap();
        for (code, want) in [
            (8, Code::Cancelled),
            (7, Code::Unavailable),
            (2, Code::Internal),
        ] {
            fault::inject(Rule::new(Site::ClientStream, Fault::Reset(code)).times(1)).unwrap();
            let failed = who(&channel).await.unwrap_err();
            assert_eq!(failed.code(), want, "{failed:?}");
        }
        fault::inject(Rule::new(Site::ClientStream, Fault::GoAway).times(1)).unwrap();
        who(&channel).await.unwrap();
        who(&channel).await.unwrap();
        assert_eq!(calls.get(), 6);
        assert_eq!(stats(Site::ClientStream).fired, 4);
    });
}

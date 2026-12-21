//! `rt::sim::stress`: long, flow-controlled streams under faults keep their
//! invariants.

use std::time::Duration;

use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::rt::sim::fault::{self, Fault, Rule, Site};
use grpc_compio::rt::sim::stress::{self, Kind, Stress};
use grpc_compio::rt::sim::{Cluster, NodeCx};
use grpc_compio::rt::{self};
use grpc_compio::server::Server;
use grpc_compio::{Code, Status};

const KINDS: [Kind; 3] = [Kind::Bidi, Kind::ClientStream, Kind::ServerStream];

/// Nodes serving the stress service with 4 KiB stream windows, so large
/// streams stall on flow control.
async fn stress_cluster(nodes: usize, name: &str) -> Cluster {
    Cluster::builder()
        .nodes(nodes)
        .name(name)
        .start(|_: NodeCx| async {
            Server::builder()
                .initial_stream_window_size(4096)
                .initial_connection_window_size(65_535)
                .add_service(stress::service())
        })
        .await
        .unwrap()
}

/// A channel with small windows too.
fn small_windows(cluster: &Cluster, node: usize) -> Channel {
    Endpoint::try_from(cluster[node].uri())
        .unwrap()
        .initial_stream_window_size(4096)
        .initial_connection_window_size(65_535)
        .connect_lazy()
}

#[test]
fn every_kind_of_stream_carries_all_its_messages_in_order() {
    rt::test(|| async {
        let cluster = stress_cluster(1, "calm").await;
        let channel = small_windows(&cluster, 0);
        for kind in KINDS {
            let report = Stress::new(kind)
                .streams(4)
                .messages(60)
                .size(2048)
                .slow_reader(Duration::from_millis(10))
                .run(&channel)
                .await;
            report.check().unwrap();
            assert_eq!(report.ok(), 4, "{kind:?}: {report:?}");
            assert_eq!(report.failed(), 0);
            for stream in report.streams() {
                assert_eq!(
                    (stream.kind, stream.received, stream.expected),
                    (kind, 60, 60)
                );
                assert!(stream.is_ok());
            }
        }
    });
}

#[test]
#[ignore = "aborts at some seeds on h2's stream-count assertion at teardown: #169"]
fn streams_cut_by_a_partition_end_with_a_status_and_no_gaps() {
    rt::test(|| async {
        let cluster = stress_cluster(1, "cut").await;
        let channel = small_windows(&cluster, 0);
        for kind in KINDS {
            let run = Stress::new(kind)
                .streams(3)
                .messages(400)
                .size(1024)
                .slow_reader(Duration::from_millis(5))
                .deadline(Duration::from_secs(5));
            let running = rt::spawn({
                let channel = channel.clone();
                async move { run.run(&channel).await }
            });
            rt::sleep(Duration::from_millis(700)).await;
            cluster.partition(&cluster[0], compio_sim::net::Group::outside());
            let report = running.await.unwrap();
            cluster.heal_all();
            // The servers' side of the streams ends at their deadlines: let it, so
            // the run doesn't end with streams open (tearing down the
            // simulation then drops their tasks after their connections, which
            // trips a debug assertion in h2).
            rt::sleep(Duration::from_secs(10)).await;
            report.check().unwrap();
            assert_eq!(report.ok(), 0, "{report:?}");
            for stream in report.streams() {
                assert_eq!(
                    stream.status.as_ref().unwrap().code(),
                    Code::DeadlineExceeded
                );
                assert!(stream.received < stream.expected);
            }
        }
    });
}

#[test]
fn streams_on_a_crashed_node_fail_without_gaps() {
    rt::test(|| async {
        let cluster = stress_cluster(1, "crash").await;
        let channel = small_windows(&cluster, 0);
        for kind in KINDS {
            let run = Stress::new(kind)
                .streams(3)
                .messages(400)
                .size(1024)
                .slow_reader(Duration::from_millis(5));
            let running = rt::spawn({
                let channel = channel.clone();
                async move { run.run(&channel).await }
            });
            rt::sleep(Duration::from_millis(500)).await;
            cluster[0].kill();
            let report = running.await.unwrap();
            report.check().unwrap();
            assert_eq!(report.failed(), 3, "{report:?}");
            cluster[0].restart();
            cluster[0].serving().await;
        }
    });
}

#[test]
fn streams_keep_their_invariants_under_latency_and_chaos() {
    rt::test(|| async {
        let cluster = stress_cluster(2, "chaos").await;
        cluster.add_latency(
            &cluster[1],
            compio_sim::net::Group::outside(),
            Duration::from_millis(30),
        );
        fault::chaos(0.02).unwrap();
        for (node, kind) in [
            (0, Kind::Bidi),
            (1, Kind::ClientStream),
            (0, Kind::ServerStream),
        ] {
            let report = Stress::new(kind)
                .streams(4)
                .messages(80)
                .size(512)
                .slow_reader(Duration::from_millis(3))
                .deadline(Duration::from_secs(20))
                .run(&small_windows(&cluster, node))
                .await;
            report.check().unwrap();
            assert_eq!(report.ok() + report.failed(), 4);
        }
    });
}

#[test]
fn a_reset_message_fails_its_stream_and_only_it() {
    rt::test(|| async {
        let cluster = stress_cluster(1, "reset").await;
        let channel = small_windows(&cluster, 0);
        // The 30th message any server stream reads resets its stream.
        let rule = Rule::new(Site::ServerMessage, Fault::Reset(8))
            .method("/grpc.sim.Stress/Bidi")
            .after(29)
            .times(1);
        fault::inject(rule).unwrap();
        let report = Stress::new(Kind::Bidi)
            .streams(1)
            .messages(60)
            .run(&channel)
            .await;
        report.check().unwrap();
        let stream = &report.streams()[0];
        assert_eq!(
            stream.status.as_ref().map(Status::code),
            Some(Code::Cancelled)
        );
        assert!(stream.received <= 30, "{stream:?}");
        // The next stream is untouched.
        let report = Stress::new(Kind::Bidi)
            .streams(2)
            .messages(60)
            .run(&channel)
            .await;
        report.check().unwrap();
        assert_eq!(report.ok(), 2);
    });
}

#[test]
fn the_stress_service_knows_its_methods() {
    rt::test(|| async {
        let cluster = stress_cluster(1, "methods").await;
        let request = grpc_compio::Request::new(());
        let codec = grpc_compio::codec::ProstCodec::<(), ()>::default();
        let unknown = grpc_compio::client::Grpc::new(cluster[0].channel())
            .unary(request, "/grpc.sim.Stress/Nope", codec)
            .await
            .unwrap_err();
        assert_eq!(unknown.code(), Code::Unimplemented);
        assert!(format!("{:?}", stress::service()).contains("StressService"));
    });
}

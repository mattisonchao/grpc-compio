//! A call that waits for its pick (here, for the resolver's first
//! addresses): dropped while it waits, or out of time.

use std::time::Duration;

use grpc_compio::client::lb::Policy;
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use grpc_compio::server::{Call, Server};
use grpc_compio::{Code, Request, Status, rt};

use crate::common::manual::ManualResolver;
use crate::common::script::{path, script};
use crate::common::start;

/// A channel whose resolver answers only when the test says so.
fn waiting_channel(resolver: &ManualResolver) -> Channel {
    Channel::balance_with(
        Endpoint::from_static("http://test"),
        resolver.clone(),
        Policy::RoundRobin,
    )
}

#[test]
fn a_call_dropped_while_it_waits_for_a_pick_leaves_the_channel_working() {
    rt::test(|| async {
        let resolver = ManualResolver::new();
        let channel = waiting_channel(&resolver);
        let waiting = rt::spawn({
            let channel = channel.clone();
            async move {
                channel
                    .call(&path("Ok"), Request::new(()), 1024)
                    .await
                    .map(drop)
            }
        });
        rt::sleep(Duration::from_millis(50)).await;
        // Cancels the call in the middle of its pick.
        drop(waiting);
        let server = start(
            script(|_call: Call| async { Status::ok("") }),
            Server::builder(),
        )
        .await;
        resolver.update([server.addr]);
        let stream = channel
            .call(&path("Ok"), Request::new(()), 1024)
            .await
            .expect("the next call opens");
        stream.close_send();
        assert!(stream.message().await.expect("ends OK").is_none());
    });
}

#[test]
fn a_deadline_that_passes_during_the_pick_fails_the_call() {
    rt::test(|| async {
        let resolver = ManualResolver::new();
        let channel = waiting_channel(&resolver);
        let mut request = Request::new(());
        request.set_timeout(Duration::from_millis(200));
        let started = rt::now();
        let status = channel
            .call(&path("Ok"), request, 1024)
            .await
            .expect_err("no address ever comes");
        assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
        assert!(rt::now() - started >= Duration::from_millis(200));
        // The channel serves the next call once it has addresses.
        let server = start(
            script(|_call: Call| async { Status::ok("") }),
            Server::builder(),
        )
        .await;
        resolver.update([server.addr]);
        let stream = channel
            .call(&path("Ok"), Request::new(()), 1024)
            .await
            .expect("the next call opens");
        stream.close_send();
        assert!(stream.message().await.expect("ends OK").is_none());
    });
}

//! Connection scaling (gRFC A105, the `max_concurrent_streams_connection_scaling`
//! interop case): when every connection to an address is at the server's
//! `SETTINGS_MAX_CONCURRENT_STREAMS`, a channel opens another, up to
//! `Endpoint::max_connections`; past that, calls wait for a stream. Runs on
//! compio and under the deterministic runtime.

use crate::common;

use std::cell::Cell;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use common::*;
use futures_core::Stream;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// Answers each message of a bidirectional stream with its id and the port
/// of the client connection the call came on.
#[derive(Clone)]
struct Peer(i64);

impl NamedService for Peer {
    const NAME: &'static str = "test.Peer";
}

impl Service for Peer {
    async fn call(&self, call: Call) -> Status {
        let id = self.0;
        Grpc::new(Codec::default())
            .streaming(call, move |req| async move {
                let port = i64::from(req.remote_addr().unwrap().port());
                let value = id * 1_000_000 + port;
                let s: Streaming<Num> = req.into_inner();
                Ok(Response::new(futures_util::StreamExt::map(s, move |n| {
                    n.map(|_| Num { value })
                })))
            })
            .await
    }
}

/// A server with `limit` streams per connection.
async fn serve(id: i64, limit: u32) -> Running {
    start(Peer(id), Server::builder().max_concurrent_streams(limit)).await
}

fn endpoint(addr: SocketAddr) -> Endpoint {
    Endpoint::from_shared(format!("http://{addr}")).unwrap()
}

/// A call kept open: its responses and the trigger that ends its requests.
struct Open {
    responses: Streaming<Num>,
    stop: Trigger,
    /// Server id and client port of the connection it went on.
    on: i64,
}

impl Open {
    /// Ends the requests and checks the call ends with OK.
    async fn finish(mut self) {
        self.stop.fire();
        assert!(self.responses.message().await.unwrap().is_none());
    }
}

/// Opens a call that stays open, and waits for its first answer.
async fn open(c: &Client<Channel>) -> Open {
    let stop = Trigger::default();
    let requests = one_then_wait(stop.clone());
    let resp = c
        .streaming(Request::new(requests), "/test.Peer/Chat", Codec::default())
        .await
        .unwrap();
    let mut responses = resp.into_inner();
    let on = responses.message().await.unwrap().unwrap().value;
    Open {
        responses,
        stop,
        on,
    }
}

/// One request message, then the end of the requests once `stop` fires.
fn one_then_wait(stop: Trigger) -> impl Stream<Item = Num> {
    futures_util::stream::unfold((true, Some(stop)), |(first, stop)| async move {
        if first {
            return Some((Num { value: 0 }, (false, stop)));
        }
        stop?.wait().await;
        None
    })
}

#[test]
fn the_third_call_opens_a_second_connection() {
    rt::test(|| async {
        let server = serve(1, 2).await;
        let c = Client::new(
            endpoint(server.addr)
                .max_connections_per_address(2)
                .connect_lazy(),
        );
        let first = open(&c).await;
        let second = open(&c).await;
        let third = open(&c).await;
        assert_eq!(first.on, second.on);
        assert_ne!(third.on, first.on);
        for call in [first, second, third] {
            call.finish().await;
        }
        server.shutdown().await;
    });
}

#[test]
fn by_default_the_third_call_waits_for_a_stream() {
    rt::test(|| async {
        let server = serve(1, 2).await;
        let c = Client::new(endpoint(server.addr).connect_lazy());
        let first = open(&c).await;
        let second = open(&c).await;
        let done = Rc::new(Cell::new(false));
        let third = {
            let (c, done) = (c.clone(), done.clone());
            rt::spawn(async move {
                let call = open(&c).await;
                done.set(true);
                call
            })
        };
        rt::sleep(Duration::from_millis(300)).await;
        assert!(!done.get(), "the third call should wait for a stream");
        let on = first.on;
        first.finish().await;
        let third = third.await.unwrap();
        assert_eq!(third.on, on);
        assert_eq!(second.on, on);
        second.finish().await;
        third.finish().await;
        server.shutdown().await;
    });
}

#[test]
fn past_max_connections_calls_wait_for_a_stream() {
    rt::test(|| async {
        let server = serve(1, 2).await;
        let c = Client::new(
            endpoint(server.addr)
                .max_connections_per_address(2)
                .connect_lazy(),
        );
        let mut calls = Vec::new();
        for _ in 0..4 {
            calls.push(open(&c).await);
        }
        let mut per_connection = BTreeMap::new();
        for call in &calls {
            *per_connection.entry(call.on).or_insert(0) += 1;
        }
        assert_eq!(per_connection.values().copied().collect::<Vec<_>>(), [2, 2]);
        let done = Rc::new(Cell::new(false));
        let fifth = {
            let (c, done) = (c.clone(), done.clone());
            rt::spawn(async move {
                let call = open(&c).await;
                done.set(true);
                call
            })
        };
        rt::sleep(Duration::from_millis(300)).await;
        assert!(!done.get(), "the fifth call should wait for a stream");
        // It waits on the first connection; a stream ending there lets it go.
        let first = calls.remove(0);
        let on = first.on;
        first.finish().await;
        let fifth = fifth.await.unwrap();
        assert_eq!(fifth.on, on);
        calls.push(fifth);
        for call in calls {
            call.finish().await;
        }
        server.shutdown().await;
    });
}

#[test]
fn extra_connections_close_with_the_channel() {
    rt::test(|| async {
        let server = serve(1, 1).await;
        let channel = endpoint(server.addr)
            .max_connections_per_address(3)
            .connect_lazy();
        let c = Client::new(channel.clone());
        let calls = [open(&c).await, open(&c).await, open(&c).await];
        let mut ons: Vec<i64> = calls.iter().map(|call| call.on).collect();
        ons.dedup();
        assert_eq!(ons.len(), 3);
        channel.close();
        for mut call in calls {
            assert!(call.responses.message().await.is_err());
        }
        // The channel dials again for the next call.
        open(&c).await.finish().await;
        server.shutdown().await;
    });
}

#[test]
fn balanced_channels_scale_each_address() {
    rt::test(|| async {
        let servers = [serve(1, 2).await, serve(2, 2).await];
        let channel = Channel::balance_list(
            servers
                .iter()
                .map(|s| endpoint(s.addr).max_connections_per_address(2)),
        );
        let c = Client::new(channel.clone());
        // Until both servers are in the rotation.
        let mut seen = [false, false];
        while seen != [true, true] {
            let call = open(&c).await;
            seen[(call.on / 1_000_000 - 1) as usize] = true;
            call.finish().await;
        }
        let mut calls = Vec::new();
        for _ in 0..6 {
            calls.push(open(&c).await);
        }
        // Round robin: three calls each; the third on a server goes on a
        // second connection to it.
        let mut per_server: BTreeMap<i64, BTreeMap<i64, usize>> = BTreeMap::new();
        for call in &calls {
            *per_server
                .entry(call.on / 1_000_000)
                .or_default()
                .entry(call.on)
                .or_insert(0) += 1;
        }
        assert_eq!(per_server.len(), 2);
        for connections in per_server.values() {
            let mut counts: Vec<usize> = connections.values().copied().collect();
            counts.sort();
            assert_eq!(counts, [1, 2]);
        }
        for call in calls {
            call.finish().await;
        }
        channel.close();
        for s in servers {
            s.shutdown().await;
        }
    });
}

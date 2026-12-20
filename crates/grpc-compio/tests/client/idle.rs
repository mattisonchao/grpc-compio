//! Channel idleness: a channel with no calls for its idle timeout lets its
//! connection go and goes idle; the next call connects again. Runs on
//! compio and under the deterministic runtime.

use crate::common;

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use common::script::*;
use common::*;
use grpc_compio::ConnectivityState;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::Server;
use grpc_compio::{Code, Request, Status, rt};

use ConnectivityState::*;

#[derive(Clone, PartialEq, prost::Message)]
struct Empty {}

const MS: Duration = Duration::from_millis(1);

/// The client address of each call the server saw: a new port is a new
/// connection.
type Peers = Rc<RefCell<Vec<SocketAddr>>>;

/// Serves `e2e.Core`: `Sleep` answers after a second, anything else at
/// once, all UNIMPLEMENTED.
async fn serve(peers: &Peers) -> Running {
    let peers = peers.clone();
    start(
        script(move |call| {
            let peers = peers.clone();
            async move {
                peers.borrow_mut().extend(call.remote_addr());
                if call.path().ends_with("/Sleep") {
                    rt::sleep(Duration::from_secs(1)).await;
                }
                Status::unimplemented("scripted")
            }
        }),
        Server::builder(),
    )
    .await
}

fn channel(addr: SocketAddr, idle: Option<Duration>) -> Channel {
    Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .idle_timeout(idle)
        .connect_lazy()
}

async fn call(channel: &Channel, method: &str) {
    let err = Client::new(channel.clone())
        .unary(
            Request::new(Empty {}),
            &path(method),
            ProstCodec::<Empty, Empty>::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.code(),
        Code::Unimplemented,
        "reached the server: {err:?}"
    );
}

/// Waits until the channel's state is `want`, for at most 10 s.
async fn until(channel: &Channel, want: ConnectivityState) {
    rt::timeout(Duration::from_secs(10), async {
        let mut state = channel.state(false);
        while state != want {
            state = channel.wait_for_state_change(state).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("never {want:?}"));
}

#[test]
fn an_unused_channel_goes_idle_and_the_next_call_reconnects() {
    rt::test(|| async {
        let peers = Peers::default();
        let server = serve(&peers).await;
        let channel = channel(server.addr, Some(200 * MS));

        call(&channel, "One").await;
        assert_eq!(channel.state(false), Ready);
        // Busy within the timeout: still the same connection.
        rt::sleep(100 * MS).await;
        call(&channel, "Two").await;
        assert_eq!(channel.state(false), Ready);

        until(&channel, Idle).await;
        // Idle stays idle until asked.
        rt::sleep(500 * MS).await;
        assert_eq!(channel.state(false), Idle);

        call(&channel, "Three").await;
        assert_eq!(channel.state(false), Ready);
        let peers = peers.borrow().clone();
        assert_eq!(peers.len(), 3);
        assert_eq!(peers[0], peers[1], "one connection while busy");
        assert_ne!(peers[1], peers[2], "a new connection after idling");

        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn a_long_call_keeps_the_channel_awake() {
    rt::test(|| async {
        let peers = Peers::default();
        let server = serve(&peers).await;
        let channel = channel(server.addr, Some(200 * MS));

        // Sleep runs a second, five idle timeouts.
        let slow = rt::spawn({
            let channel = channel.clone();
            async move { call(&channel, "Sleep").await }
        });
        rt::sleep(800 * MS).await;
        assert_eq!(channel.state(false), Ready);
        slow.await.unwrap();
        // Then, with no calls, it goes idle.
        until(&channel, Idle).await;

        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn no_idle_timeout_stays_connected() {
    rt::test(|| async {
        let peers = Peers::default();
        let server = serve(&peers).await;
        let channel = channel(server.addr, None);
        call(&channel, "One").await;
        rt::sleep(Duration::from_secs(3)).await;
        assert_eq!(channel.state(false), Ready);
        call(&channel, "Two").await;
        let peers = peers.borrow().clone();
        assert_eq!(peers[0], peers[1]);

        drop(channel);
        server.shutdown().await;
    });
}

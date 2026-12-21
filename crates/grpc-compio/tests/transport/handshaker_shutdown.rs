//! A graceful stop while a connection is in a custom handshake (the
//! `handshaker_with` hook, ALTS's): the server returns at once and the
//! connection's handshake is abandoned, as gRPC C++ shuts down a handshake
//! in progress. On compio.

use crate::common;

use std::io;
use std::time::Duration;

use common::script::*;
use common::*;
use grpc_compio::credentials::AuthInfo;
use grpc_compio::server::{IncomingConnection, Server};
use grpc_compio::transport::{BoxedIo, Handshaken, ServerHandshaker};
use grpc_compio::{Status, rt};

/// A handshake that never ends.
struct Stuck;

impl ServerHandshaker for Stuck {
    const AUTH_INFO: AuthInfo = AuthInfo::ALTS;

    async fn handshake(&self, _io: BoxedIo, _peer: &IncomingConnection) -> io::Result<Handshaken> {
        std::future::pending().await
    }
}

#[test]
fn a_stop_abandons_a_handshake_in_progress() {
    rt::test(|| async {
        let server = start(
            script(|_call| async { Status::ok("") }),
            Server::builder().handshaker_with(|| Stuck).unwrap(),
        )
        .await;
        let _client = rt::TcpStream::connect(server.addr).await.unwrap();
        rt::sleep(Duration::from_millis(100)).await;
        let started = rt::now();
        rt::timeout(Duration::from_secs(10), server.shutdown())
            .await
            .expect("the server returns");
        assert!(rt::now() - started < Duration::from_millis(500));
        // The connection sees the shutdown and ends.
        rt::sleep(Duration::from_millis(50)).await;
    });
}

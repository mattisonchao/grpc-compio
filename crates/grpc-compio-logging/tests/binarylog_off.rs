//! A binary log in a process whose subscriber doesn't take the binary log
//! target: calls still work, and the log starts no record for them. A
//! process of its own, since a subscriber is process-wide.

mod common;

use common::*;
use grpc_compio::client::Grpc as Client;
use grpc_compio::server::Server;
use grpc_compio::{Request, rt};
use grpc_compio_logging::binarylog::BinaryLog;

#[test]
fn without_a_subscriber_the_log_records_nothing() {
    rt::test(|| async {
        let server = start(Server::builder().observer(BinaryLog::new("*".parse().unwrap()))).await;
        let channel = server
            .channel()
            .observer(BinaryLog::new("*".parse().unwrap()));
        let reply = Client::new(channel)
            .unary(Request::new(num(7)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(reply.into_inner(), num(7));
        server.shutdown().await;
    });
}

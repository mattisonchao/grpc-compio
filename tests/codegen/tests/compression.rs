//! Generated clients and servers with compression: `send_compressed` and
//! `accept_compressed` on both. Runs on compio and under the deterministic
//! runtime.

#[path = "../../../crates/grpc-compio/tests/common/mod.rs"]
mod common;

use codegen_tests::Calc;
use codegen_tests::pb::Num;
use codegen_tests::pb::math_client::MathClient;
use codegen_tests::pb::math_server::MathServer;
use common::*;
use futures_util::stream;
use grpc_compio::codec::CompressionEncoding;
use grpc_compio::transport::Server;
use grpc_compio::{Code, rt};

fn num(value: i64) -> Num {
    Num { value }
}

#[test]
fn compressed_both_ways() {
    rt::test(|| async {
        for encoding in [CompressionEncoding::Gzip, CompressionEncoding::Zstd] {
            let service = MathServer::new(Calc::default())
                .accept_compressed(encoding)
                .send_compressed(encoding);
            let server = start(service, Server::builder()).await;
            let client = MathClient::connect(format!("http://{}", server.addr))
                .await
                .unwrap()
                .send_compressed(encoding)
                .accept_compressed(encoding);

            let r = client.double(num(21)).await.unwrap();
            assert_eq!(
                r.metadata().get("grpc-encoding").unwrap(),
                encoding.as_str()
            );
            assert_eq!(r.into_inner().value, 42);

            let r = client.sum(stream::iter((1..=10).map(num))).await.unwrap();
            assert_eq!(r.into_inner().value, 55);

            drop(client);
            server.shutdown().await;
        }
    });
}

#[test]
fn server_without_compression_refuses_compressed_requests() {
    rt::test(|| async {
        let server = start(MathServer::new(Calc::default()), Server::builder()).await;
        let client = MathClient::connect(format!("http://{}", server.addr))
            .await
            .unwrap()
            .send_compressed(CompressionEncoding::Gzip);
        let err = client.double(num(1)).await.unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        // Responses go plain to a client that accepts gzip, from a server
        // that sends none.
        let client = MathClient::connect(format!("http://{}", server.addr))
            .await
            .unwrap()
            .accept_compressed(CompressionEncoding::Gzip);
        let r = client.double(num(2)).await.unwrap();
        assert!(r.metadata().get("grpc-encoding").is_none());
        assert_eq!(r.into_inner().value, 4);
        drop(client);
        server.shutdown().await;
    });
}

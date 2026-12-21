//! A proxy whose host name doesn't resolve: the dial fails before any
//! connection, and the call fails `Unavailable`, naming the proxy.

use grpc_compio::client::{Endpoint, GrpcService, Proxy};
use grpc_compio::{Code, Request, rt};

use crate::common::script::path;

/// `.invalid` never resolves (RFC 6761), so the proxy can't be reached and
/// the call fails `Unavailable` with the lookup error, without waiting for
/// a connection.
#[test]
fn a_proxy_whose_name_does_not_resolve_fails_unavailable() {
    rt::test(|| async {
        let channel = Endpoint::from_static("http://127.0.0.1:1")
            .proxy(Proxy::new("http://no-such-proxy.invalid:3128").unwrap())
            .connect_lazy();
        let failed = async {
            let stream = channel
                .call(&path("Unreached"), Request::new(()), 1024)
                .await?;
            stream.close_send();
            while stream.message().await?.is_some() {}
            Ok::<(), grpc_compio::Status>(())
        };
        let err = failed.await.expect_err("no connection can be made");
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        assert!(
            err.message()
                .contains("resolve proxy no-such-proxy.invalid:3128"),
            "the error names the proxy it couldn't resolve: {err:?}"
        );
        channel.close();
    });
}

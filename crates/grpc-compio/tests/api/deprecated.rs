//! The names that 0.13 and 0.14 renamed still work, with a deprecation
//! warning, and mean what the new names do.
#![allow(deprecated)]

use grpc_compio::credentials::{AuthInfo, AuthKind, AuthType, Protection, SecurityLevel};

#[test]
fn the_old_credentials_names_are_the_new_ones() {
    for info in [AuthInfo::INSECURE, AuthInfo::TLS, AuthInfo::ALTS] {
        assert_eq!(info.auth_type(), info.kind());
        assert_eq!(info.security_level(), info.protection());
    }
    let level: SecurityLevel = SecurityLevel::PrivacyAndIntegrity;
    assert_eq!(level, Protection::Privacy);
    assert_eq!(Protection::NoSecurity, Protection::None);
    assert_eq!(Protection::IntegrityOnly, Protection::Integrity);
    let kind: AuthType = AuthKind::Tls;
    assert_eq!(kind, AuthKind::Tls);
}

#[cfg(feature = "server")]
#[test]
fn the_old_keepalive_enforcement_names_still_build() {
    use std::time::Duration;

    use grpc_compio::server::Server;

    let old = Server::builder()
        .http2_keepalive_min_time(Duration::from_secs(10))
        .http2_keepalive_permit_without_stream(true);
    let new = Server::builder()
        .http2_keepalive_min_interval(Duration::from_secs(10))
        .http2_keepalive_permit_while_idle(true);
    assert_eq!(format!("{old:?}"), format!("{new:?}"));
}

/// `layer` adds an interceptor on each builder, in one order with those
/// `interceptor` adds, and `Layered` is `InterceptedService`.
#[cfg(all(feature = "client", feature = "server", feature = "prost"))]
#[test]
fn the_old_layer_names_add_interceptors() {
    use grpc_compio::client::{Endpoint, Grpc, GrpcService, SlotAwareChannel};
    use grpc_compio::codec::ProstCodec;
    use grpc_compio::server::{Call, Listener, ListenerOptions, Server};
    use grpc_compio::service::{ClientInterceptor, InterceptedService, Interceptor, Layered};
    use grpc_compio::{Request, Status, rt};

    use crate::common::Trigger;
    use crate::common::script::{Script, path, script};

    /// Adds `name` to the call's `x-passed` metadata, on a server.
    fn server_side(name: &'static str) -> impl Interceptor {
        async move |call: &mut Call| {
            let name = name.parse().unwrap();
            call.headers_mut().append("x-passed", name);
            Ok(())
        }
    }

    /// The same, on a client.
    fn client_side(name: &'static str) -> impl ClientInterceptor {
        async move |_: &str, request: &mut Request<()>| {
            let name = name.parse().unwrap();
            request.metadata_mut().append("x-passed", name);
            Ok(())
        }
    }

    /// What a call on `channel` passed, as the handler saw it.
    async fn passed(channel: impl GrpcService) -> String {
        Grpc::new(channel)
            .unary(
                Request::new(()),
                &path("Passed"),
                ProstCodec::<(), ()>::default(),
            )
            .await
            .expect_err("the handler ends every call so")
            .message()
            .to_owned()
    }

    rt::test(|| async {
        let service = script(|call: Call| async move {
            let names = call.headers().get_all("x-passed").iter();
            let names: Vec<_> = names.map(|name| name.to_str().unwrap()).collect();
            Status::aborted(names.join(" "))
        });
        let wrapped: InterceptedService<Script, _> = Layered::new(service, server_side("service"));
        let any = "127.0.0.1:0".parse().unwrap();
        let listener = Listener::bind(any, ListenerOptions::new()).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Trigger::default();
        let router = Server::builder()
            .layer(server_side("first"))
            .interceptor(server_side("second"))
            .add_service(wrapped)
            .layer(server_side("router"))
            .listener(listener);
        let serving = rt::spawn(router.serve_with_shutdown(stop.clone().wait()));

        let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
        let channel = endpoint.connect_lazy().layer(client_side("channel"));
        assert_eq!(
            passed(channel.clone()).await,
            "channel first second router service"
        );
        let slots = SlotAwareChannel::new(endpoint).layer(client_side("slots"));
        assert_eq!(
            passed(slots.clone()).await,
            "slots first second router service"
        );
        channel.close();
        slots.shutdown();
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

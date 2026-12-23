//! Channels made from gRPC targets (`dns:`, `ipv4:`, `ipv6:`, `unix:`,
//! `passthrough:`, scheme-less, and a registered custom scheme), with real
//! calls through them.

use crate::common;

#[cfg(unix)]
use std::cell::Cell;
use std::net::SocketAddr;
#[cfg(unix)]
use std::path::PathBuf;

use common::script::*;
use common::*;
use grpc_compio::client::__internal::{ResolverBuilder, TargetUri};
use grpc_compio::client::lb::Policy;
use grpc_compio::client::resolver::{BoxResolver, Resolution, ResolverRegistry, StaticResolver};
use grpc_compio::client::{Channel, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::Server;
use grpc_compio::transport::Error;
use grpc_compio::{Code, Request, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Empty {}

/// Answers every call UNIMPLEMENTED: a call that gets it reached the server.
async fn serve() -> Running {
    start(
        script(|_call| async { Status::unimplemented("reached") }),
        Server::builder(),
    )
    .await
}

async fn reaches(channel: &Channel) {
    let err = Client::new(channel.clone())
        .unary(
            Request::new(Empty {}),
            &path("Any"),
            ProstCodec::<Empty, Empty>::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unimplemented, "{err:?}");
}

#[test]
fn standard_targets_reach_the_server() {
    rt::test(|| async {
        let server = serve().await;
        let port = server.addr.port();
        for target in [
            format!("ipv4:127.0.0.1:{port}"),
            format!("ipv4:127.0.0.1:{port},127.0.0.1:{port}"),
            format!("dns:///127.0.0.1:{port}"),
            format!("dns:///localhost:{port}"),
            format!("localhost:{port}"),
            format!("127.0.0.1:{port}"),
            format!("passthrough:///127.0.0.1:{port}"),
            format!("passthrough:///localhost:{port}"),
        ] {
            let channel = Channel::from_target(&target).unwrap();
            reaches(&channel).await;
        }
        server.shutdown().await;
    });
}

#[test]
fn ipv6_targets() {
    rt::test(|| async {
        let listener = grpc_compio::server::Listener::bind(
            "[::1]:0".parse().unwrap(),
            grpc_compio::server::ListenerOptions::new(),
        )
        .await;
        // Some hosts have no IPv6 loopback.
        let Ok(listener) = listener else { return };
        let addr: SocketAddr = listener.local_addr().unwrap();
        let stop = Trigger::default();
        let mut server = Server::builder();
        let router = server.add_service(script(|_call| async { Status::unimplemented("v6") }));
        let serving = rt::spawn(
            router
                .listener(listener)
                .serve_with_shutdown(stop.clone().wait()),
        );
        let channel = Channel::from_target(&format!("ipv6:[::1]:{}", addr.port())).unwrap();
        reaches(&channel).await;
        drop(channel);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[cfg(unix)]
fn socket_path() -> PathBuf {
    thread_local! {
        static NEXT: Cell<u32> = const { Cell::new(0) };
    }
    let n = NEXT.with(|n| n.replace(n.get() + 1));
    let thread = format!("{:?}", std::thread::current().id());
    let thread: String = thread.chars().filter(char::is_ascii_digit).collect();
    std::env::temp_dir().join(format!(
        "grpc-compio-targets-{}-{thread}-{n}.sock",
        std::process::id()
    ))
}

#[cfg(unix)]
#[test]
fn unix_targets() {
    rt::test(|| async {
        let path = socket_path();
        let listener = grpc_compio::server::Listener::bind_unix(&path)
            .await
            .unwrap();
        let stop = Trigger::default();
        let mut server = Server::builder();
        let router = server.add_service(script(|_call| async { Status::unimplemented("unix") }));
        let serving = rt::spawn(
            router
                .listener(listener)
                .serve_with_shutdown(stop.clone().wait()),
        );
        let absolute = path.display().to_string();
        for target in [format!("unix:{absolute}"), format!("unix://{absolute}")] {
            let channel = Channel::from_target(&target).unwrap();
            reaches(&channel).await;
        }
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

/// `local:port` resolves to 127.0.0.1 at that port, twice, for balancing.
struct Local;

impl ResolverBuilder for Local {
    fn scheme(&self) -> &str {
        "local"
    }

    fn build(&self, target: &TargetUri) -> Result<Resolution, Error> {
        let port: u16 = target
            .endpoint()
            .parse()
            .map_err(|_| Error::InvalidUri(format!("{target}: not a port")))?;
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        Ok(Resolution::Resolver(BoxResolver::new(StaticResolver::new(
            [addr, addr],
        ))))
    }
}

#[test]
fn a_registered_scheme_resolves_its_targets() {
    rt::test(|| async {
        let server = serve().await;
        let mut registry = ResolverRegistry::new();
        registry.register(Local);
        let target = format!("local:{}", server.addr.port());
        let channel =
            Channel::from_target_with(&target, &registry, Policy::RoundRobin, |e| e).unwrap();
        reaches(&channel).await;
        reaches(&channel).await;
        // Without it, the target is a DNS name.
        assert_eq!(ResolverRegistry::new().target(&target).scheme(), "dns");
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn bad_targets_are_errors() {
    for target in [
        "ipv4:not-an-ip:80",
        "ipv6:127.0.0.1",
        // Without the dns-records feature, a DNS server can't be named;
        // with it, only by address.
        #[cfg(not(feature = "dns-records"))]
        "dns://8.8.8.8/example.com",
        "dns://dns.example/example.com",
        "unix:",
        "localhost:notaport",
    ] {
        let err = Channel::from_target(target).unwrap_err();
        assert!(matches!(err, Error::InvalidUri(_)), "{target}: {err}");
    }
}

/// `dns://<server>/host:port` asks that DNS server for the host's
/// addresses, as gRPC C++ does.
#[cfg(feature = "dns-records")]
#[test]
fn a_dns_authority_names_the_dns_server() {
    rt::test(|| async {
        let server = serve().await;
        let dns = crate::dns::FakeDns::start().await;
        dns.ip("svc.test", std::net::Ipv4Addr::LOCALHOST);
        let target = format!("dns://{}/svc.test:{}", dns.addr(), server.addr.port());
        let channel = Channel::from_target(&target).unwrap();
        reaches(&channel).await;
        let asked: Vec<String> = dns.queries().into_iter().map(|(name, ..)| name).collect();
        // The host as given first (it has a dot, ndots is 1 unless the
        // system says otherwise); a family it has no records of then goes
        // on through the system's search domains, as in gRPC C++ (#128).
        assert_eq!(
            asked.first().map(String::as_str),
            Some("svc.test"),
            "{asked:?}"
        );
        assert!(
            asked
                .iter()
                .all(|name| name == "svc.test" || name.starts_with("svc.test.")),
            "{asked:?}"
        );
        server.shutdown().await;
    });
}

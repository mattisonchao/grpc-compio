//! A channel's tonic-style constructors and debug forms, and a target whose
//! address makes no authority. Nothing here connects.

use grpc_compio::client::__internal::{ResolverBuilder, TargetUri};
use grpc_compio::client::lb::Policy;
use grpc_compio::client::resolver::{BoxResolver, Resolution, ResolverRegistry, StaticResolver};
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::transport::Error;
use grpc_compio::{Status, rt};

/// `Channel::from_static`, `from_shared` and `builder` make endpoints, as
/// tonic's do; `builder` refuses a URI with no host.
#[test]
fn channel_constructors_make_endpoints() {
    let uri = "http://127.0.0.1:50051/";
    let from_static = Channel::from_static("http://127.0.0.1:50051");
    let from_shared = Channel::from_shared("http://127.0.0.1:50051").unwrap();
    let built = Channel::builder(http::Uri::from_static("http://127.0.0.1:50051")).unwrap();
    for endpoint in [from_static, from_shared, built] {
        assert_eq!(endpoint.uri().to_string(), uri);
    }
    assert!(Channel::from_shared("not a uri").is_err());
    assert!(Channel::builder(http::Uri::from_static("/no/host")).is_err());
}

/// An observer that sees nothing.
struct Quiet;

struct QuietSpan;

impl CallSpan for QuietSpan {
    fn on_end(self, _status: &Status, _elapsed: std::time::Duration) {}
}

impl CallObserver for Quiet {
    type Span = QuietSpan;

    fn on_start(&self, _call: &CallInfo<'_>) -> QuietSpan {
        QuietSpan
    }
}

/// An endpoint's debug form counts its observers, and a channel's names
/// its target.
#[test]
fn debug_forms_count_observers_and_name_the_target() {
    rt::test(|| async {
        let endpoint = Endpoint::from_static("http://127.0.0.1:50051").observer(Quiet);
        let text = format!("{endpoint:?}");
        assert!(text.contains("1 CallObserver(s)"), "{text}");
        let channel = endpoint.connect_lazy();
        let text = format!("{channel:?}");
        assert!(text.contains("127.0.0.1:50051"), "{text}");
    });
}

/// `odd:` targets resolve to nothing; their address is no authority.
struct Odd;

impl ResolverBuilder for Odd {
    fn scheme(&self) -> &str {
        "odd"
    }

    fn build(&self, _target: &TargetUri) -> Result<Resolution, Error> {
        Ok(Resolution::Resolver(BoxResolver::new(StaticResolver::new(
            std::iter::empty::<std::net::SocketAddr>(),
        ))))
    }
}

/// A target whose address can't be an authority still makes a channel:
/// its endpoint's authority falls back to `localhost`.
#[test]
fn a_target_with_no_authority_falls_back_to_localhost() {
    rt::test(|| async {
        let mut registry = ResolverRegistry::new();
        registry.register(Odd);
        let mut seen = None;
        let channel =
            Channel::from_target_with("odd:not^an^authority", &registry, Policy::RoundRobin, |e| {
                seen = Some(e.uri().clone());
                e
            })
            .unwrap();
        assert_eq!(seen.unwrap().authority().unwrap().as_str(), "localhost");
        drop(channel);
    });
}

//! How a channel applies each call's configuration: filters on retried
//! attempts and on calls that never open, the earliest of two timeouts, a
//! resolver's config selector, and the call's user agent.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::client::__internal::{
    CallConfig, ConfigSelector, FilterRequest, FilterStart, RouteFilter, RouteFilterCall,
};
use grpc_compio::client::__internal::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::client::service_config::RetryPolicy;
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::server::{Call, Server};
use grpc_compio::{Code, Request, Status, rt};

use crate::common::script::{Seen, forever, path, script};
use crate::common::{Refusing, Running, start};
use grpc_compio::client::lb::Policy;

/// A server: `Flaky` fails its first call UNAVAILABLE and answers the
/// next; `Hold` never answers; anything else answers at once.
async fn server(seen: &Seen) -> Running {
    let seen = seen.clone();
    let service = script(move |mut call: Call| {
        let guard = seen.start(&call);
        let first = seen.calls.get() == 1;
        async move {
            let _ = call.requests.message().await;
            if call.path() == path("Hold") {
                forever().await;
            }
            if call.path() == path("Flaky") && first {
                return guard.finish(Status::unavailable("try again"));
            }
            call.responses.send_headers();
            let _ = call.responses.send_message(Bytes::from_static(b"ok")).await;
            guard.finish(Status::new(Code::Ok, ""))
        }
    });
    start(service, Server::builder()).await
}

fn endpoint(addr: std::net::SocketAddr) -> Endpoint {
    Endpoint::from_shared(format!("http://{addr}")).unwrap()
}

/// One call of `method` with `request`; its status.
async fn call_with(channel: &Channel, method: &str, request: Request<()>) -> Result<(), Status> {
    let stream = channel
        .call(&path(method), request, 4 * 1024 * 1024)
        .await?;
    stream.send_message(Bytes::from_static(b"x")).await?;
    stream.close_send();
    while stream.message().await?.is_some() {}
    Ok(())
}

async fn call(channel: &Channel, method: &str) -> Result<(), Status> {
    call_with(channel, method, Request::new(())).await
}

/// What a filter saw, in order.
type Log = Rc<RefCell<Vec<String>>>;

/// Logs each attempt's request headers and the end; refuses the headers
/// of attempt `refuse` (counting from 1), if set.
struct Logging {
    log: Log,
    refuse: Option<usize>,
}

struct LoggingCall {
    log: Log,
    refuse: Option<usize>,
    attempts: usize,
}

impl RouteFilter for Logging {
    fn new_call(&self, _path: &str) -> Box<dyn RouteFilterCall> {
        Box::new(LoggingCall {
            log: self.log.clone(),
            refuse: self.refuse,
            attempts: 0,
        })
    }
}

impl RouteFilterCall for LoggingCall {
    fn start(&mut self, _request: &mut FilterRequest<'_>) -> FilterStart {
        FilterStart::proceed()
    }

    fn on_request_headers(&mut self, _headers: &mut MetadataMap) -> Result<(), Status> {
        self.attempts += 1;
        self.log
            .borrow_mut()
            .push(format!("request headers {}", self.attempts));
        if self.refuse == Some(self.attempts) {
            return Err(Status::internal("refused by the filter"));
        }
        Ok(())
    }

    fn on_end(&mut self, status: &Status) {
        self.log
            .borrow_mut()
            .push(format!("end {:?}", status.code()));
    }
}

/// Gives every call these filters, retry policy and timeout.
#[derive(Clone, Default)]
struct Config {
    filters: Vec<Rc<dyn RouteFilter>>,
    retry: Option<RetryPolicy>,
    timeout: Option<Duration>,
}

impl ConfigSelector for Config {
    fn select(&self, _path: &str, _md: &MetadataMap) -> Result<CallConfig, Status> {
        let mut config = CallConfig::default();
        config.filters = self.filters.clone();
        config.retry_policy = self.retry.clone();
        config.timeout = self.timeout;
        Ok(config)
    }
}

fn retry_unavailable() -> RetryPolicy {
    RetryPolicy::new(
        3,
        Duration::from_millis(1),
        Duration::from_millis(1),
        1.0,
        [Code::Unavailable],
    )
    .unwrap()
}

/// A retried call's filters see the headers of each attempt.
#[test]
fn filters_see_each_retried_attempt() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = server(&seen).await;
        let channel = Channel::from_endpoint(endpoint(server.addr));
        let log = Log::default();
        channel.set_config_selector(Config {
            filters: vec![Rc::new(Logging {
                log: log.clone(),
                refuse: None,
            })],
            retry: Some(retry_unavailable()),
            ..Config::default()
        });
        call(&channel, "Flaky").await.unwrap();
        assert_eq!(seen.calls.get(), 2);
        assert_eq!(
            *log.borrow(),
            ["request headers 1", "request headers 2", "end Ok"]
        );
        channel.shutdown();
        server.shutdown().await;
    });
}

/// A filter that refuses a retry's headers ends the call with its status,
/// and the retry is never sent.
#[test]
fn a_filter_can_refuse_a_retry() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = server(&seen).await;
        let channel = Channel::from_endpoint(endpoint(server.addr));
        let log = Log::default();
        channel.set_config_selector(Config {
            filters: vec![Rc::new(Logging {
                log: log.clone(),
                refuse: Some(2),
            })],
            retry: Some(retry_unavailable()),
            ..Config::default()
        });
        let status = call(&channel, "Flaky").await.unwrap_err();
        assert_eq!(status.code(), Code::Internal, "{status:?}");
        assert_eq!(status.message(), "refused by the filter");
        assert_eq!(seen.calls.get(), 1, "the retry was sent");
        channel.shutdown();
        server.shutdown().await;
    });
}

/// A call that can't open (no server) still ends its filters, after
/// they saw its headers.
#[test]
fn a_call_that_never_opens_ends_its_filters() {
    rt::test(|| async {
        let refusing = Refusing::new("10.0.9.2");
        let channel = Channel::from_endpoint(endpoint(refusing.addr));
        let log = Log::default();
        channel.set_config_selector(Config {
            filters: vec![Rc::new(Logging {
                log: log.clone(),
                refuse: None,
            })],
            ..Config::default()
        });
        let status = call(&channel, "Hello").await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        assert_eq!(*log.borrow(), ["request headers 1", "end Unavailable"]);
        channel.shutdown();
    });
}

/// With a timeout on the endpoint and a shorter one in the call's config,
/// the shorter wins.
#[test]
fn the_earliest_of_the_endpoint_and_config_timeouts_wins() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = server(&seen).await;
        let channel =
            Channel::from_endpoint(endpoint(server.addr).timeout(Duration::from_secs(60)));
        channel.set_config_selector(Config {
            timeout: Some(Duration::from_millis(100)),
            ..Config::default()
        });
        let start = rt::now();
        let status = call(&channel, "Hold").await.unwrap_err();
        assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
        assert!(rt::now() - start < Duration::from_secs(30));
        channel.shutdown();
        server.shutdown().await;
    });
}

/// Denies calls to `Denied`.
struct Denying;

impl ConfigSelector for Denying {
    fn select(&self, path: &str, _md: &MetadataMap) -> Result<CallConfig, Status> {
        if path.ends_with("/Denied") {
            return Err(Status::permission_denied(
                "denied by the resolver's selector",
            ));
        }
        Ok(CallConfig::default())
    }
}

/// Resolves to one address, with the [`Denying`] selector, once.
struct WithSelector(Option<std::net::SocketAddr>);

impl NameResolver for WithSelector {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        match self.0.take() {
            Some(addr) => Ok(ResolverUpdate::new([ResolvedEndpoint::new([addr])])
                .with_config_selector(Rc::new(Denying))),
            None => std::future::pending().await,
        }
    }
}

/// The config selector a resolver gives configures the channel's calls.
#[test]
fn a_resolvers_config_selector_configures_calls() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = server(&seen).await;
        let channel = Channel::balance_with(
            endpoint(server.addr),
            WithSelector(Some(server.addr)),
            Policy::default(),
        );
        // The first call waits for the resolver; the next sees its selector.
        call(&channel, "Hello").await.unwrap();
        let status = call(&channel, "Denied").await.unwrap_err();
        assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
        assert_eq!(seen.calls.get(), 1);
        channel.shutdown();
        server.shutdown().await;
    });
}

/// A call's own `user-agent` goes before the channel's.
#[test]
fn a_calls_user_agent_goes_first() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = server(&seen).await;
        let channel = Channel::from_endpoint(endpoint(server.addr));
        let mut request = Request::new(());
        request
            .metadata_mut()
            .insert("user-agent", "my-app/1".parse().unwrap());
        call_with(&channel, "Hello", request).await.unwrap();
        let agent = seen.headers.borrow()["user-agent"]
            .to_str()
            .unwrap()
            .to_owned();
        assert!(agent.starts_with("my-app/1 grpc-compio/"), "{agent}");
        channel.shutdown();
        server.shutdown().await;
    });
}

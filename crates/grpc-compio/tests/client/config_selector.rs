//! Per-call configuration (gRFC A31) on real calls: the service config's
//! method settings, a channel's own ConfigSelector, call filters, and what
//! the picker is told.

use crate::common;

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use common::script::*;
use common::*;
use grpc_compio::client::__internal::RequestHash;
use grpc_compio::client::__internal::{
    CallConfig, ConfigSelector, FilterRequest, FilterStart, RouteFilter, RouteFilterCall,
};
use grpc_compio::client::lb::{Backend, PickInfo, Picker, Policy};
use grpc_compio::client::resolver::StaticResolver;
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::MetadataMap;
use grpc_compio::server::Server;
use grpc_compio::{Code, Request, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Blob {
    #[prost(bytes = "vec", tag = "1")]
    data: Vec<u8>,
}

const MS: Duration = Duration::from_millis(1);

/// What the server saw of each call: its method and its `x-filter`.
type Seen = Rc<RefCell<Vec<(String, Option<String>)>>>;

/// Serves `e2e.Slot`: `Sleep` answers after a second; `Big` answers with a
/// 1000-byte message; anything else answers with an empty message. Each
/// response carries `x-reply: yes`.
async fn serve(seen: &Seen) -> Running {
    let seen = seen.clone();
    start(
        script(move |mut call| {
            let seen = seen.clone();
            async move {
                let tag = call
                    .headers()
                    .get("x-filter")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                seen.borrow_mut().push((call.path().to_owned(), tag));
                if call.path().ends_with("/Sleep") {
                    rt::sleep(Duration::from_secs(1)).await;
                }
                let len = if call.path().ends_with("/Big") {
                    1000
                } else {
                    0
                };
                let mut headers = http::HeaderMap::new();
                headers.insert("x-reply", "yes".parse().unwrap());
                call.responses
                    .set_metadata(grpc_compio::metadata::MetadataMap::from_headers(headers));
                let _ = call.requests.message().await;
                let reply = framed_msg(&Blob { data: vec![1; len] });
                let _ = call.responses.send_message(reply.slice(5..)).await;
                Status::ok("")
            }
        }),
        Server::builder(),
    )
    .await
}

fn endpoint(addr: SocketAddr) -> Endpoint {
    Endpoint::from_shared(format!("http://{addr}")).unwrap()
}

async fn call(channel: &Channel, method: &str, len: usize) -> Result<(), Status> {
    Client::new(channel.clone())
        .unary(
            Request::new(Blob { data: vec![0; len] }),
            &path(method),
            ProstCodec::<Blob, Blob>::default(),
        )
        .await
        .map(drop)
}

#[test]
fn service_config_sets_timeout_and_size_limits() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = serve(&seen).await;
        let config = r#"{"methodConfig": [
                {"name": [{"service": "e2e.Slot", "method": "Sleep"}], "timeout": "0.1s"},
                {"name": [{"service": "e2e.Slot", "method": "Big"}],
                 "maxResponseMessageBytes": 100},
                {"name": [{"service": "e2e.Slot", "method": "Small"}],
                 "maxRequestMessageBytes": 10}
            ]}"#
        .parse::<ServiceConfig>()
        .unwrap();
        let channel = Channel::from_endpoint(endpoint(server.addr).service_config(config));

        let start = rt::now();
        let err = call(&channel, "Sleep", 0).await.unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert!(rt::now() - start < Duration::from_millis(900));

        let err = call(&channel, "Big", 0).await.unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted, "{err:?}");

        // The request size limit holds before anything is sent.
        // n bytes of data encode as n + 2.
        let err = call(&channel, "Small", 9).await.unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted, "{err:?}");
        call(&channel, "Small", 8).await.unwrap();
        // Other methods have no limits.
        call(&channel, "Other", 5000).await.unwrap();

        drop(channel);
        server.shutdown().await;
    });
}

/// Fails `/e2e.Slot/Denied`, and gives every other call this timeout.
struct Selector(Duration);

impl ConfigSelector for Selector {
    fn select(&self, path: &str, _md: &MetadataMap) -> Result<CallConfig, Status> {
        if path.ends_with("/Denied") {
            return Err(Status::permission_denied("no route"));
        }
        let mut config = CallConfig::default();
        config.timeout = Some(self.0);
        Ok(config)
    }
}

#[test]
fn a_channel_selector_replaces_the_service_config() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = serve(&seen).await;
        let channel = Channel::from_endpoint(endpoint(server.addr));
        // No service config: Sleep takes its second.
        call(&channel, "Sleep", 0).await.unwrap();

        channel.set_config_selector(Selector(100 * MS));
        let err = call(&channel, "Denied", 0).await.unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);
        assert!(
            !seen.borrow().iter().any(|(m, _)| m.ends_with("/Denied")),
            "never sent"
        );
        let err = call(&channel, "Sleep", 0).await.unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);

        drop(channel);
        server.shutdown().await;
    });
}

/// What a filter saw, in order.
type Log = Rc<RefCell<Vec<String>>>;

/// Delays each call, tags its requests with `x-filter`, fails calls to
/// `Abort` at the start, fails responses for `RejectReply`, and logs the
/// steps.
struct Tagging {
    log: Log,
    delay: Duration,
}

struct TaggingCall {
    log: Log,
    delay: Duration,
    method: String,
}

impl RouteFilter for Tagging {
    fn new_call(&self, path: &str) -> Box<dyn RouteFilterCall> {
        Box::new(TaggingCall {
            log: self.log.clone(),
            delay: self.delay,
            method: path.to_owned(),
        })
    }
}

impl RouteFilterCall for TaggingCall {
    fn start(&mut self, request: &mut FilterRequest<'_>) -> FilterStart {
        self.log.borrow_mut().push("start".into());
        if request.path.ends_with("/Abort") {
            return FilterStart::fail(Status::unavailable("injected")).after(self.delay);
        }
        FilterStart::proceed().after(self.delay)
    }

    fn on_request_headers(&mut self, headers: &mut MetadataMap) -> Result<(), Status> {
        self.log.borrow_mut().push("request headers".into());
        headers.insert("x-filter", "tagged".parse().unwrap());
        Ok(())
    }

    fn on_response_headers(&mut self, headers: &mut MetadataMap) -> Result<(), Status> {
        let reply = headers
            .get("x-reply")
            .map(|v| v.to_str().unwrap().to_owned());
        self.log
            .borrow_mut()
            .push(format!("response headers {reply:?}"));
        if self.method.ends_with("/RejectReply") {
            return Err(Status::internal("rejected by the filter"));
        }
        Ok(())
    }

    fn on_end(&mut self, status: &Status) {
        self.log
            .borrow_mut()
            .push(format!("end {:?}", status.code()));
    }
}

struct WithFilter(Rc<dyn RouteFilter>);

impl ConfigSelector for WithFilter {
    fn select(&self, _path: &str, _md: &MetadataMap) -> Result<CallConfig, Status> {
        let mut config = CallConfig::default();
        config.filters = vec![self.0.clone()];
        Ok(config)
    }
}

#[test]
fn filters_see_every_step_and_can_delay_or_fail_a_call() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = serve(&seen).await;
        let channel = Channel::from_endpoint(endpoint(server.addr));
        let log = Log::default();
        channel.set_config_selector(WithFilter(Rc::new(Tagging {
            log: log.clone(),
            delay: 50 * MS,
        })));

        let start = rt::now();
        call(&channel, "Hello", 0).await.unwrap();
        assert!(rt::now() - start >= 50 * MS, "delayed");
        assert_eq!(
            *log.borrow(),
            [
                "start",
                "request headers",
                "response headers Some(\"yes\")",
                "end Ok"
            ]
        );
        assert_eq!(
            seen.borrow().last().unwrap(),
            &(path("Hello"), Some("tagged".to_owned()))
        );

        log.borrow_mut().clear();
        let before = seen.borrow().len();
        let err = call(&channel, "Abort", 0).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(*log.borrow(), ["start", "end Unavailable"]);
        assert_eq!(seen.borrow().len(), before, "never sent");

        log.borrow_mut().clear();
        let err = call(&channel, "RejectReply", 0).await.unwrap_err();
        assert_eq!(err.code(), Code::Internal);
        assert_eq!(
            *log.borrow(),
            [
                "start",
                "request headers",
                "response headers Some(\"yes\")",
                "end Internal"
            ]
        );

        drop(channel);
        server.shutdown().await;
    });
}

/// A pick attribute.
#[derive(Debug, Clone, PartialEq)]
struct Tag(&'static str);

/// Sets a pick attribute and a request hash from `x-user`.
struct Hashing;

impl ConfigSelector for Hashing {
    fn select(&self, _path: &str, md: &MetadataMap) -> Result<CallConfig, Status> {
        let mut config = CallConfig::default();
        config.request_hash = md
            .get("x-user")
            .map(|v| v.as_bytes().iter().map(|b| u64::from(*b)).sum());
        config.extensions.insert(Tag("from the selector"));
        Ok(config)
    }
}

/// Records what each pick was told, and picks the first backend.
#[derive(Clone, Default)]
struct Recording(Rc<RefCell<Vec<Told>>>);

/// What one pick was told: the request hash and the tag.
type Told = (Option<u64>, Option<Tag>);

impl Picker for Recording {
    fn pick(&self, call: &PickInfo<'_>, _ready: &[Backend]) -> usize {
        let tag = call.extensions().get::<Tag>().cloned();
        let hash = call.extensions().get::<RequestHash>().map(|h| h.0);
        self.0.borrow_mut().push((hash, tag));
        0
    }
}

#[test]
fn the_picker_gets_the_attributes_and_hash() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = serve(&seen).await;
        let picks = Recording::default();
        let channel = Channel::balance_with(
            endpoint(server.addr),
            StaticResolver::new([server.addr]),
            Policy::custom(picks.clone()),
        );
        channel.set_config_selector(Hashing);
        let mut request = Request::new(Blob::default());
        request
            .metadata_mut()
            .insert("x-user", "ab".parse().unwrap());
        Client::new(channel.clone())
            .unary(request, &path("Hi"), ProstCodec::<Blob, Blob>::default())
            .await
            .unwrap();
        let picks = picks.0.borrow().clone();
        assert!(!picks.is_empty());
        assert!(
            picks
                .iter()
                .all(|p| *p == (Some(97 + 98), Some(Tag("from the selector")))),
            "{picks:?}"
        );

        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn the_earlier_deadline_wins() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = serve(&seen).await;
        let channel = Channel::from_endpoint(endpoint(server.addr));
        // Far enough from the call's own 0.05 s for a busy machine, and
        // still before Sleep ends by itself.
        channel.set_config_selector(Selector(900 * MS));
        let mut request = Request::new(Blob::default());
        request.set_timeout(50 * MS);
        let start: Instant = rt::now();
        let err = Client::new(channel.clone())
            .unary(request, &path("Sleep"), ProstCodec::<Blob, Blob>::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert!(rt::now() - start < 850 * MS, "{:?}", rt::now() - start);

        drop(channel);
        server.shutdown().await;
    });
}

/// A call dropped while it is still opening (waiting for a connection)
/// ends its filters CANCELLED.
#[test]
fn a_call_dropped_while_opening_ends_its_filters() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = serve(&seen).await;
        let addr = server.addr;
        server.shutdown().await;
        let channel = Channel::from_endpoint(endpoint(addr));
        let log = Log::default();
        channel.set_config_selector(WithFilter(Rc::new(Tagging {
            log: log.clone(),
            delay: Duration::ZERO,
        })));
        let mut request = Request::new(Blob::default());
        request.set_wait_for_ready(true);
        let client = Client::new(channel.clone());
        let method = path("Hello");
        let call = client.unary(request, &method, ProstCodec::<Blob, Blob>::default());
        assert!(rt::timeout(100 * MS, call).await.is_err());
        assert_eq!(*log.borrow(), ["start", "request headers", "end Cancelled"]);
        channel.close();
    });
}

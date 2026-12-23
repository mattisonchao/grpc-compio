//! Per-call credentials on a channel whose config selector gives its calls
//! route filters: credentials that fail end the call before it is sent,
//! and the filters see that end. Runs on compio.

use std::cell::RefCell;
use std::rc::Rc;

use bytes::Bytes;
use grpc_compio::client::__internal::{
    CallConfig, ConfigSelector, FilterRequest, FilterStart, RouteFilter, RouteFilterCall,
};
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use grpc_compio::credentials::{CallCredentials, CredentialsRequest};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::server::{Call, Server};
use grpc_compio::{Code, Request, Status};

use crate::common::script::{Seen, path, script};
use crate::common::start;

/// Fails with `UNAVAILABLE`; needs no transport security.
struct Failing;

impl CallCredentials for Failing {
    async fn metadata(&self, _: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
        Err(Status::unavailable("token service down"))
    }

    fn requires_transport_security(&self) -> bool {
        false
    }
}

/// A route filter that records the status each call ends with.
struct Ends(Rc<RefCell<Vec<Code>>>);

struct EndsCall(Rc<RefCell<Vec<Code>>>);

impl RouteFilter for Ends {
    fn new_call(&self, _path: &str) -> Box<dyn RouteFilterCall> {
        Box::new(EndsCall(self.0.clone()))
    }
}

impl RouteFilterCall for EndsCall {
    fn start(&mut self, _request: &mut FilterRequest<'_>) -> FilterStart {
        FilterStart::proceed()
    }

    fn on_end(&mut self, status: &Status) {
        self.0.borrow_mut().push(status.code());
    }
}

struct Filtered(Rc<dyn RouteFilter>);

impl ConfigSelector for Filtered {
    fn select(&self, _path: &str, _md: &MetadataMap) -> Result<CallConfig, Status> {
        let mut config = CallConfig::default();
        config.filters = vec![self.0.clone()];
        Ok(config)
    }
}

#[test]
fn failing_per_call_credentials_end_the_filters_and_send_nothing() {
    grpc_compio::rt::test(|| async {
        let seen = Seen::default();
        let service = script({
            let seen = seen.clone();
            move |mut call: Call| {
                let guard = seen.start(&call);
                async move {
                    call.responses.send_headers();
                    let _ = call.responses.send_message(Bytes::new()).await;
                    guard.finish(Status::ok(""))
                }
            }
        });
        let server = start(service, Server::builder()).await;
        let channel = Channel::from_endpoint(
            Endpoint::from_shared(format!("http://{}", server.addr)).unwrap(),
        );
        let ends = Rc::new(RefCell::new(Vec::new()));
        channel.set_config_selector(Filtered(Rc::new(Ends(ends.clone()))));

        let mut request = Request::new(());
        request.set_call_credentials(Failing);
        let failed = match channel.call(&path("Call"), request, 1024).await {
            Ok(_) => panic!("the call's credentials fail it"),
            Err(status) => status,
        };
        assert_eq!(failed.code(), Code::Unavailable, "{failed:?}");
        assert_eq!(failed.message(), "token service down");
        assert_eq!(*ends.borrow(), [Code::Unavailable]);
        assert_eq!(seen.calls.get(), 0, "nothing reached the server");
        server.shutdown().await;
    });
}

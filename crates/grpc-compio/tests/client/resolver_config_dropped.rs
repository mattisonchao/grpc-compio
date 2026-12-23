//! A resolver that stops sending a service config: the channel goes back
//! to its own (here none, so no retry throttling) and keeps serving.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use grpc_compio::client::__internal::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::client::lb::Policy;
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use grpc_compio::server::Server;
use grpc_compio::{Request, Status, rt};

use crate::common::script::{path, script};
use crate::common::start;

/// A resolver fed by the test: each update it is given, in order.
#[derive(Clone, Default)]
struct Feed(Rc<RefCell<(VecDeque<ResolverUpdate>, Option<Waker>)>>);

impl Feed {
    fn push(&self, update: ResolverUpdate) {
        let waker = {
            let mut feed = self.0.borrow_mut();
            feed.0.push_back(update);
            feed.1.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl NameResolver for Feed {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        poll_fn(|cx| {
            let mut feed = self.0.borrow_mut();
            match feed.0.pop_front() {
                Some(update) => Poll::Ready(Ok(update)),
                None => {
                    feed.1 = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }
}

/// One call, to its end.
async fn call(channel: &Channel) -> Result<(), Status> {
    let stream = channel.call(&path("Count"), Request::new(()), 1024).await?;
    stream.close_send();
    while stream.message().await?.is_some() {}
    Ok(())
}

/// The first update carries a service config with retry throttling, the
/// second (to another server) none. Calls keep working, and those after
/// the second update reach the new server, under the channel's own config.
#[test]
fn an_update_without_a_service_config_falls_back_to_the_channels_own() {
    rt::test(|| async {
        let counts = [Rc::new(Cell::new(0u32)), Rc::new(Cell::new(0u32))];
        let counting = |count: &Rc<Cell<u32>>| {
            let count = count.clone();
            script(move |_| {
                count.set(count.get() + 1);
                async { Status::ok("") }
            })
        };
        let old = start(counting(&counts[0]), Server::builder()).await;
        let new = start(counting(&counts[1]), Server::builder()).await;

        let feed = Feed::default();
        feed.push(
            ResolverUpdate::new([ResolvedEndpoint::new([old.addr])]).with_service_config(
                r#"{"retryThrottling": {"maxTokens": 10, "tokenRatio": 0.5}}"#,
            ),
        );
        let template = Endpoint::from_shared(format!("http://{}", old.addr)).unwrap();
        let channel = Channel::balance_with(template, feed.clone(), Policy::PickFirst);
        call(&channel)
            .await
            .expect("a call under the resolver's config");
        assert_eq!(counts[0].get(), 1);

        feed.push(ResolverUpdate::new([ResolvedEndpoint::new([new.addr])]));
        // The channel takes the update on its own task: call until one
        // reaches the new server (bounded).
        let give_up = rt::now() + Duration::from_secs(10);
        while counts[1].get() == 0 {
            assert!(rt::now() < give_up, "no call reached the new server");
            call(&channel).await.expect("calls keep working");
            rt::sleep(Duration::from_millis(5)).await;
        }
        channel.close();
        old.shutdown().await;
        new.shutdown().await;
    });
}

//! The `grpc-timeout` a call sends is the time left until its deadline as
//! its stream opens, not the timeout it was given: the time spent waiting
//! for a connection is gone. Runs on compio and under the deterministic
//! runtime.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::{Endpoint, GrpcService};
use grpc_compio::server::Call;
use grpc_compio::transport::Server;
use grpc_compio::{Request, Status, rt};

use crate::common::script::{path, script};
use crate::common::{Running, rebind};

/// A `grpc-timeout` value as a duration.
pub fn timeout_of(value: &str) -> Duration {
    let (count, unit) = value.split_at(value.len() - 1);
    assert!((1..=8).contains(&count.len()), "{value}");
    let count: u64 = count.parse().unwrap();
    match unit {
        "H" => Duration::from_secs(count * 3600),
        "M" => Duration::from_secs(count * 60),
        "S" => Duration::from_secs(count),
        "m" => Duration::from_millis(count),
        "u" => Duration::from_micros(count),
        "n" => Duration::from_nanos(count),
        _ => panic!("{value}"),
    }
}

#[test]
fn the_first_attempt_sends_the_time_left_after_connecting() {
    rt::test(|| async {
        // A port nothing listens on yet.
        let addr = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        let calling = rt::spawn({
            let channel = channel.clone();
            async move {
                let mut request = Request::new(());
                request.set_timeout(Duration::from_secs(20));
                request.set_wait_for_ready(true);
                let stream = channel.call(&path("Call"), request, 1024).await?;
                stream.close_send();
                stream.headers().await.map(drop)
            }
        });
        rt::sleep(Duration::from_secs(1)).await;
        let sent = Rc::new(RefCell::new(None));
        let seen = sent.clone();
        let service = script(move |call: Call| {
            let timeout = call
                .headers()
                .get("grpc-timeout")
                .map(|v| v.to_str().unwrap().to_owned());
            *seen.borrow_mut() = timeout;
            async { Status::ok("") }
        });
        let listener = rebind(addr).await;
        let stop = crate::common::Trigger::default();
        let router = Server::builder().add_service(service);
        let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
        let server = Running {
            addr,
            stop,
            serving,
        };
        calling.await.unwrap().unwrap();
        let sent = sent.borrow().clone().expect("the call sends grpc-timeout");
        let left = timeout_of(&sent);
        assert!(
            left <= Duration::from_secs(19) && left > Duration::from_secs(10),
            "sent {sent}: the time left after a second's wait, not the timeout"
        );
        drop(channel);
        server.shutdown().await;
    });
}

/// With no deadline, no `grpc-timeout` is sent.
#[test]
fn no_deadline_sends_no_timeout() {
    rt::test(|| async {
        let sent = Rc::new(RefCell::new(Some(String::new())));
        let seen = sent.clone();
        let service = script(move |call: Call| {
            *seen.borrow_mut() = call
                .headers()
                .get("grpc-timeout")
                .map(|v| v.to_str().unwrap().to_owned());
            async { Status::ok("") }
        });
        let server = crate::common::start(service, Server::builder()).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        let stream = channel
            .call(&path("Call"), Request::new(()), 1024)
            .await
            .unwrap();
        stream.close_send();
        stream.headers().await.unwrap();
        assert_eq!(*sent.borrow(), None);
        drop(channel);
        server.shutdown().await;
    });
}

//! The `grpc-timeout` a call sends is the time left until its deadline as
//! its stream opens, not the timeout it was given: the time spent waiting
//! for a connection is gone. Runs on compio and under the deterministic
//! runtime.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::{Duration, Instant};

use grpc_compio::client::{Endpoint, GrpcService};
use grpc_compio::server::Call;
use grpc_compio::server::Server;
use grpc_compio::{Request, Status, rt};

use crate::common::Running;
use crate::common::script::{path, script};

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
        // A port nothing listens on yet, held for this test: a port picked
        // and freed was taken by another test's server, which answered the
        // call (#188). While held, a dial there is refused, so the call
        // connects only once the server below listens.
        let port = crate::common::HeldPort::new().await;
        let addr = port.addr;
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        // When the call starts: its deadline counts from there, which on a
        // loaded machine can be well after the task was spawned (#188).
        let started: Rc<Cell<Option<Instant>>> = Rc::default();
        let calling = rt::spawn({
            let (channel, started) = (channel.clone(), started.clone());
            async move {
                let mut request = Request::new(());
                request.set_timeout(Duration::from_secs(20));
                request.set_wait_for_ready(true);
                started.set(Some(rt::now()));
                let stream = channel.call(&path("Call"), request, 1024).await?;
                stream.close_send();
                stream.headers().await.map(drop)
            }
        });
        while started.get().is_none() {
            rt::sleep(Duration::from_millis(5)).await;
        }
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
        // The call can only connect, and send its first attempt, once the
        // listener below listens, which is after this. (Read after the
        // listener is made, the time would also count how long this task
        // waited to resume, while the call may have gone already.)
        let waited = rt::now() - started.get().unwrap();
        let listener = port.listener().await;
        let stop = crate::common::Trigger::default();
        let router = Server::builder().add_service(service);
        let serving = rt::spawn(
            router
                .listener(listener)
                .serve_with_shutdown(stop.clone().wait()),
        );
        let server = Running {
            addr,
            stop,
            serving,
        };
        calling.await.unwrap().unwrap();
        let sent = sent.borrow().clone().expect("the call sends grpc-timeout");
        let left = timeout_of(&sent);
        // The time left when it was sent: at most the timeout less the
        // wait, not the timeout. The call sets its deadline a moment after
        // `started` (4 ms seen under load, #188): 100 ms covers that and
        // still tells the time left from the 20 s timeout.
        assert!(
            left <= Duration::from_secs(20) - waited + Duration::from_millis(100),
            "sent {sent} after waiting {waited:?}: the time left, not the timeout"
        );
        assert!(left > Duration::from_secs(10), "sent {sent}");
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

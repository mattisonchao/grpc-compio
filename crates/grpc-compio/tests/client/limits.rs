//! A channel's own limits, `Endpoint::concurrency_limit` and
//! `Endpoint::rate_limit`: calls past them wait their turn, or until their
//! deadline.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use grpc_compio::client::{CoreAwareChannel, Endpoint, GrpcService};
use grpc_compio::{Code, Request, Status, rt};

use crate::common::script::{Script, path, script};
use crate::common::start;

/// What the server saw: calls running now, the most at once, and when
/// each arrived.
#[derive(Default)]
struct Load {
    running: Cell<u32>,
    most: Cell<u32>,
    arrivals: RefCell<Vec<Instant>>,
}

/// Holds each call for `hold`, then answers OK.
fn holding(load: &Rc<Load>, hold: Duration) -> Script {
    let load = load.clone();
    script(move |_call| {
        let load = load.clone();
        async move {
            load.running.set(load.running.get() + 1);
            load.most.set(load.most.get().max(load.running.get()));
            load.arrivals.borrow_mut().push(rt::now());
            rt::sleep(hold).await;
            load.running.set(load.running.get() - 1);
            Status::ok("")
        }
    })
}

/// Makes a call to `method` and waits for its end.
async fn finish(
    channel: &impl GrpcService,
    method: &str,
    request: Request<()>,
) -> Result<(), Status> {
    let stream = channel.call(&path(method), request, 1024).await?;
    stream.close_send();
    while stream.message().await?.is_some() {}
    Ok(())
}

fn with_timeout(timeout: Duration) -> Request<()> {
    let mut request = Request::new(());
    request.set_timeout(timeout);
    request
}

#[test]
fn calls_beyond_the_concurrency_limit_wait() {
    rt::test(|| async {
        let load = Rc::new(Load::default());
        let hold = Duration::from_millis(100);
        let server = start(holding(&load, hold), Default::default()).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .concurrency_limit(2)
            .connect_lazy();
        // Clones share the limit.
        let other = channel.clone();
        let start = rt::now();
        let calls = (0..6).map(|i| {
            let channel = if i % 2 == 0 { &channel } else { &other };
            finish(channel, "Hold", Request::new(()))
        });
        for result in join_all(calls).await {
            result.unwrap();
        }
        assert_eq!(load.most.get(), 2);
        assert_eq!(load.arrivals.borrow().len(), 6);
        // Three rounds of two.
        assert!(rt::now() - start >= hold * 3);
        server.shutdown().await;
    });
}

#[test]
fn a_waiting_call_fails_at_its_deadline() {
    rt::test(|| async {
        let load = Rc::new(Load::default());
        let server = start(
            holding(&load, Duration::from_millis(500)),
            Default::default(),
        )
        .await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .concurrency_limit(1)
            .connect_lazy();
        let held = rt::spawn({
            let channel = channel.clone();
            async move { finish(&channel, "Hold", Request::new(())).await }
        });
        rt::sleep(Duration::from_millis(50)).await;
        let err = finish(&channel, "Hold", with_timeout(Duration::from_millis(100)))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert!(err.message().contains("concurrency limit"), "{err:?}");
        assert_eq!(
            load.arrivals.borrow().len(),
            1,
            "it never reached the server"
        );
        held.await.unwrap().unwrap();

        // A call that fails to open gives its place back at once.
        let err = finish(&channel, "no/such path", Request::new(()))
            .await
            .unwrap_err();
        assert_ne!(err.code(), Code::DeadlineExceeded);
        finish(&channel, "Hold", with_timeout(Duration::from_secs(5)))
            .await
            .unwrap();
        assert_eq!(load.arrivals.borrow().len(), 2);
        server.shutdown().await;
    });
}

#[test]
fn the_rate_stays_under_the_limit() {
    rt::test(|| async {
        let load = Rc::new(Load::default());
        let server = start(holding(&load, Duration::ZERO), Default::default()).await;
        let per = Duration::from_millis(200);
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .rate_limit(2, per)
            .connect_lazy();
        let start = rt::now();
        let calls = (0..6).map(|_| finish(&channel, "Hold", Request::new(())));
        for result in join_all(calls).await {
            result.unwrap();
        }
        let mut arrivals = load.arrivals.borrow().clone();
        arrivals.sort();
        // Call i starts in period i / 2 at the earliest.
        for (i, arrived) in arrivals.iter().enumerate() {
            let earliest = per * (i as u32 / 2);
            assert!(
                *arrived - start >= earliest,
                "call {i}: {:?}",
                *arrived - start
            );
        }
        server.shutdown().await;
    });
}

#[test]
fn a_call_waiting_for_the_rate_fails_at_its_deadline() {
    rt::test(|| async {
        let load = Rc::new(Load::default());
        let server = start(holding(&load, Duration::ZERO), Default::default()).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .rate_limit(1, Duration::from_secs(10))
            .concurrency_limit(4)
            .connect_lazy();
        finish(&channel, "Hold", Request::new(())).await.unwrap();
        let start = rt::now();
        let err = finish(&channel, "Hold", with_timeout(Duration::from_millis(100)))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert!(err.message().contains("rate limit"), "{err:?}");
        assert!(rt::now() - start < Duration::from_secs(5));
        assert_eq!(load.arrivals.borrow().len(), 1);
        server.shutdown().await;
    });
}

#[test]
fn a_core_aware_channel_keeps_its_endpoint_limits() {
    rt::test(|| async {
        let load = Rc::new(Load::default());
        let server = start(
            holding(&load, Duration::from_millis(50)),
            Default::default(),
        )
        .await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .concurrency_limit(1);
        let channel = CoreAwareChannel::new(endpoint);
        let call = || finish(&channel, "Hold", Request::new(()));
        for result in join_all([call(), call(), call()]).await {
            result.unwrap();
        }
        assert_eq!(load.most.get(), 1);
        assert_eq!(load.arrivals.borrow().len(), 3);
        server.shutdown().await;
    });
}

/// Two request messages of 1,019 bytes (1,024 framed) to a server whose
/// stream window is 1,024: the first fills the window, so the second waits
/// for the server's WINDOW_UPDATE as it reads; both arrive (#185).
#[test]
fn a_request_bigger_than_the_servers_window_waits_for_it() {
    rt::test(|| async {
        let service = script(|mut call| async move {
            let mut total = 0;
            while let Ok(Some(message)) = call.requests.message().await {
                total += message.len();
            }
            call.responses.send_headers();
            let answer = bytes::Bytes::from(total.to_string());
            let _ = call.responses.send_message(answer).await;
            Status::ok("")
        });
        let server = start(
            service,
            grpc_compio::server::Server::builder().initial_stream_window_size(1024),
        )
        .await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        let stream = channel
            .call(&path("Sum"), Request::new(()), 1024)
            .await
            .unwrap();
        for _ in 0..2 {
            stream
                .send_message(bytes::Bytes::from(vec![7u8; 1019]))
                .await
                .unwrap();
        }
        stream.close_send();
        let answer = stream.message().await.unwrap().expect("one answer");
        assert_eq!(answer, bytes::Bytes::from((2 * 1019).to_string()));
        while stream.message().await.unwrap().is_some() {}
        channel.shutdown();
        server.shutdown().await;
    });
}

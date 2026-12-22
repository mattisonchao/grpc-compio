//! Dialing: backoff after failed dials, servers that aren't HTTP/2 or aren't there, wait-for-ready, reconnects and many concurrent calls.

use super::*;

/// How many times a channel made by `endpoint` dials, in `window` after it
/// is asked to connect, to a listener that drops every connection at once.
async fn dials_in(endpoint: impl Fn(SocketAddr) -> Endpoint, window: Duration) -> usize {
    dials_answered_in(endpoint, window, b"").await
}

/// [`dials_in`], to a listener that reads the start of every connection,
/// writes `reply` and drops it, as a TLS server does to a plaintext client.
async fn dials_answered_in(
    endpoint: impl Fn(SocketAddr) -> Endpoint,
    window: Duration,
    reply: &'static [u8],
) -> usize {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let dials = Rc::new(Cell::new(0));
    let accepting = {
        let dials = dials.clone();
        rt::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                dials.set(dials.get() + 1);
                if !reply.is_empty() {
                    let mut head = [0u8; 5];
                    let _ = stream.read_exact(&mut head).await;
                    let _ = stream.write_all(reply).await;
                }
                drop(stream);
            }
        })
    };
    let channel = endpoint(addr).connect_lazy();
    channel.state(true);
    rt::sleep(window).await;
    let n = dials.get();
    drop(channel);
    drop(accepting);
    n
}

/// When a channel with `backoff` (the default without one) starts its first
/// `n` dials, as its connector sees them; each dial fails at once. These are
/// the client's own times, so a retry's gap is at least its backoff however
/// loaded the machine is: a server's accepts, timed instead, could see the
/// first dial late and the gap short, and a fixed window could end before
/// even the first dial (#190).
async fn dial_starts(
    backoff: Option<(Duration, f64, Duration)>,
    n: usize,
) -> Vec<std::time::Instant> {
    let starts = Rc::new(std::cell::RefCell::new(Vec::new()));
    let log = starts.clone();
    let mut endpoint = Endpoint::from_static("http://127.0.0.1:1").connector(move |_target| {
        log.borrow_mut().push(rt::now());
        async {
            Err::<rt::TcpStream, _>(std::io::Error::from(std::io::ErrorKind::ConnectionRefused))
        }
    });
    if let Some((initial, multiplier, max)) = backoff {
        endpoint = endpoint.connect_backoff(initial, multiplier, max);
    }
    let channel = endpoint.connect_lazy();
    channel.state(true);
    rt::timeout(Duration::from_secs(60), async {
        while starts.borrow().len() < n {
            rt::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the channel keeps dialing");
    drop(channel);
    starts.take()
}

#[test]
fn failed_dials_back_off() {
    rt::test(|| async {
        // gRPC's default: the first retry waits 1 s ± 20 %.
        let starts = dial_starts(None, 2).await;
        let first = starts[1] - starts[0];
        assert!(
            first >= Duration::from_millis(800),
            "retried after {first:?}"
        );
        // 50 ms, then doubling to at most 100 ms (± 20 %): each retry
        // waits at least its backoff, which grows.
        let fast = (Duration::from_millis(50), 2.0, Duration::from_millis(100));
        let starts = dial_starts(Some(fast), 5).await;
        let gaps: Vec<Duration> = starts.windows(2).map(|w| w[1] - w[0]).collect();
        assert!(gaps[0] >= Duration::from_millis(40), "{gaps:?}");
        assert!(
            gaps[1..].iter().all(|g| *g >= Duration::from_millis(80)),
            "{gaps:?}"
        );
        // How many fit in a window holds on compio-sim's virtual clock.
        if cfg!(compio_sim) {
            let plain = |addr| Endpoint::from_shared(format!("http://{addr}")).unwrap();
            let fast = |addr| plain(addr).connect_backoff(fast.0, fast.1, fast.2);
            let n = dials_in(fast, Duration::from_millis(700)).await;
            assert!((4..=12).contains(&n), "{n} dials");
        }
    });
}

/// A TLS alert, as a TLS server answers a plaintext client.
const TLS_ALERT: &[u8] = &[0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x32];

/// A server that answers in something other than HTTP/2 (here a TLS
/// server's alert) and closes: a failed dial, which backs off, and calls
/// fail UNAVAILABLE.
#[test]
fn a_server_that_does_not_speak_http2_is_a_failed_dial() {
    rt::test(|| async {
        let plain = |addr| Endpoint::from_shared(format!("http://{addr}")).unwrap();
        let n = dials_answered_in(plain, Duration::from_millis(700), TLS_ALERT).await;
        assert_eq!(n, 1, "no retry before the first backoff ends");

        let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let _accepting = rt::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut head = [0u8; 5];
                let _ = stream.read_exact(&mut head).await;
                let _ = stream.write_all(TLS_ALERT).await;
            }
        });
        let err = client(addr)
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
    });
}

#[test]
fn no_server_is_unavailable() {
    rt::test(|| async {
        let addr = rt::nothing_listens();
        let c = client(addr);
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        // In backoff now: fails fast with the same code.
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
    });
}

#[test]
fn wait_for_ready_waits_for_the_server() {
    rt::test(|| async {
        let port = common::HeldPort::new().await;
        let addr = port.addr;
        let c = client(addr);
        // With a deadline and no server: DeadlineExceeded, not Unavailable.
        let mut req = Request::new(num(1));
        req.set_wait_for_ready(true);
        req.set_timeout(Duration::from_millis(300));
        let err = c
            .unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        // A server that starts later is reached.
        let starter = rt::spawn(async move {
            rt::sleep(Duration::from_millis(200)).await;
            let listener = port.listener().await;
            let mut server = Server::builder();
            let stop = Trigger::default();
            let serving = rt::spawn(
                server
                    .add_service(Svc::default())
                    .listener(listener)
                    .serve_with_shutdown(stop.clone().wait()),
            );
            (stop, serving)
        });
        let mut req = Request::new(num(5));
        req.set_wait_for_ready(true);
        req.set_timeout(Duration::from_secs(30));
        let resp = c
            .unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 5);
        let (stop, serving) = starter.await.unwrap();
        c.inner().close();
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn reconnects_after_the_server_restarts() {
    rt::test(|| async {
        // The port stays this test's while its server restarts there.
        let port = common::HeldPort::new().await;
        let server = common::start_on(port.listener().await, Svc::default(), Server::builder());
        let addr = server.addr;
        let c = client(addr);
        let r = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await;
        assert_eq!(r.unwrap().into_inner().value, 1);
        c.inner().close();
        server.shutdown().await;
        // A new server on the same port.
        let listener = port.listener().await;
        let stop = Trigger::default();
        let mut builder = Server::builder();
        let serving = rt::spawn(
            builder
                .add_service(Svc::default())
                .listener(listener)
                .serve_with_shutdown(stop.clone().wait()),
        );
        let r = c
            .unary(Request::new(num(2)), "/test.Svc/Echo", Codec::default())
            .await;
        assert_eq!(r.unwrap().into_inner().value, 2);
        c.inner().close();
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn many_concurrent_calls_on_one_channel() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let mut calls = Vec::new();
        for i in 0..100 {
            let c = c.clone();
            calls.push(rt::spawn(async move {
                c.unary(Request::new(num(i)), "/test.Svc/Echo", Codec::default())
                    .await
                    .unwrap()
                    .into_inner()
                    .value
            }));
        }
        for (i, call) in calls.into_iter().enumerate() {
            assert_eq!(call.await.unwrap(), i as i64);
        }
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn connect_reports_failure() {
    rt::test(|| async {
        let addr = rt::nothing_listens();
        let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
        assert!(endpoint.connect().await.is_err());
        assert!(Endpoint::from_shared("http://").is_err());
        assert!(Endpoint::from_shared("ftp://example.com:1").is_err());
        // `https` needs the tls feature.
        assert_eq!(
            Endpoint::from_shared("https://example.com:1").is_ok(),
            cfg!(feature = "tls")
        );
    });
}

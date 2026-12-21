//! Dialing: backoff after failed dials, servers that aren't HTTP/2 or aren't there, wait-for-ready, reconnects and many concurrent calls.

use super::*;

async fn free_addr() -> SocketAddr {
    let l = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    l.local_addr().unwrap()
}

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

#[test]
fn failed_dials_back_off() {
    rt::test(|| async {
        let plain = |addr| Endpoint::from_shared(format!("http://{addr}")).unwrap();
        // gRPC's default: the first retry waits 1 s ± 20 %.
        let n = dials_in(plain, Duration::from_millis(700)).await;
        assert_eq!(n, 1, "no retry before the first backoff ends");
        // 50 ms, then 100 ms each: dials at about 0, 50, 150, 250, ...
        let fast = |addr| {
            plain(addr).connect_backoff(Duration::from_millis(50), 2.0, Duration::from_millis(100))
        };
        let n = dials_in(fast, Duration::from_millis(700)).await;
        assert!((4..=12).contains(&n), "{n} dials");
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
        let addr = free_addr().await;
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
        let addr = free_addr().await;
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
            let listener = common::rebind(addr).await;
            let mut server = Server::builder();
            let stop = Trigger::default();
            let serving = rt::spawn(
                server
                    .add_service(Svc::default())
                    .serve_with_listener(listener, stop.clone().wait()),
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
        let server = start(Svc::default(), Server::builder()).await;
        let addr = server.addr;
        let c = client(addr);
        let r = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await;
        assert_eq!(r.unwrap().into_inner().value, 1);
        c.inner().close();
        server.shutdown().await;
        // A new server on the same port.
        let listener = common::rebind(addr).await;
        let stop = Trigger::default();
        let mut builder = Server::builder();
        let serving = rt::spawn(
            builder
                .add_service(Svc::default())
                .serve_with_listener(listener, stop.clone().wait()),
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
        let addr = free_addr().await;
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

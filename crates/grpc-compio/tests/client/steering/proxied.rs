//! Steering through an HTTP CONNECT proxy (gRFC A1): the steered
//! connection's `CONNECT core-K` runs inside the proxy's tunnel, to the
//! port the tunnel goes to.

use super::*;
use grpc_compio::client::Proxy;

/// A CONNECT proxy that tunnels to the address asked; the CONNECT lines it
/// got.
struct TunnelProxy {
    addr: SocketAddr,
    connects: Rc<RefCell<Vec<String>>>,
    _accepting: rt::JoinHandle<()>,
}

impl TunnelProxy {
    async fn start() -> TunnelProxy {
        let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let connects = Rc::new(RefCell::new(Vec::new()));
        let log = connects.clone();
        let accepting = rt::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                rt::spawn(tunnel(stream, log.clone())).detach();
            }
        });
        TunnelProxy {
            addr,
            connects,
            _accepting: accepting,
        }
    }
}

async fn tunnel(mut client: rt::TcpStream, connects: Rc<RefCell<Vec<String>>>) {
    let mut head = Vec::new();
    let mut buf = [0u8; 1024];
    let end = loop {
        if let Some(at) = head.windows(4).position(|w| w == b"\r\n\r\n") {
            break at + 4;
        }
        match client.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => head.extend_from_slice(&buf[..n]),
        }
    };
    let rest = head.split_off(end);
    let head = String::from_utf8(head).unwrap();
    let line = head.lines().next().unwrap().to_owned();
    connects.borrow_mut().push(line.clone());
    let target: SocketAddr = line
        .strip_prefix("CONNECT ")
        .and_then(|r| r.strip_suffix(" HTTP/1.1"))
        .and_then(|t| t.parse().ok())
        .expect("a CONNECT to an address");
    let Ok(mut server) = rt::TcpStream::connect(target).await else {
        return;
    };
    // Flushed: the streams buffer writes.
    let ok = b"HTTP/1.1 200 Connection established\r\n\r\n";
    if client.write_all(ok).await.is_err() || client.flush().await.is_err() {
        return;
    }
    if server.write_all(&rest).await.is_err() || server.flush().await.is_err() {
        return;
    }
    let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
}

#[test]
fn a_steered_connection_goes_through_the_proxy() {
    rt::test(|| async {
        let front = Front::start(3, plain, &[]).await;
        let proxy = TunnelProxy::start().await;
        let endpoint = Endpoint::from_shared(format!("http://{}", front.addr))
            .unwrap()
            .max_connections_per_address(1)
            .proxy(Proxy::new(&format!("http://{}", proxy.addr)).unwrap());
        let channel = CoreAwareChannel::new(endpoint).route_by(by_shard);
        let c = Client::new(channel.clone());
        let first = call(&c, 2, 0).await.unwrap();
        assert_eq!((first.core, first.hint), (0, Some(2)));
        let steered = until_steered(&c, 2).await;
        assert_eq!(steered.core, 2);
        assert_ne!(steered.conn, first.conn);
        // Both connections are tunnels to the server; the steered one asked
        // for core 2 inside its tunnel.
        let connects = proxy.connects.borrow().clone();
        assert!(connects.len() >= 2, "{connects:?}");
        let to_front = format!("CONNECT {} HTTP/1.1", front.addr);
        assert!(
            connects.iter().all(|line| *line == to_front),
            "{connects:?}"
        );
        assert_eq!(front.connects(), [2]);
        channel.shutdown();
        front.stop().await;
    });
}

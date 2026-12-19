//! The HTTP/2 settings a client sends when it connects, read off the wire
//! by a server that only reads.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::Endpoint;
use grpc_compio::rt;
use tokio::io::AsyncReadExt;

/// SETTINGS_ENABLE_PUSH.
const ENABLE_PUSH: u16 = 0x2;

/// Accepts one connection, reads the client's preface and its first frame
/// (SETTINGS), and returns the settings as (identifier, value) pairs.
async fn first_settings() -> Vec<(u16, u32)> {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Rc::new(RefCell::new(None));
    let reading = {
        let seen = seen.clone();
        rt::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut preface = [0u8; 24];
            stream.read_exact(&mut preface).await.unwrap();
            assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
            let mut head = [0u8; 9];
            stream.read_exact(&mut head).await.unwrap();
            assert_eq!(head[3], 0x4, "the first frame is SETTINGS");
            let len = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
            let mut payload = vec![0u8; len];
            stream.read_exact(&mut payload).await.unwrap();
            let settings: Vec<(u16, u32)> = payload
                .as_chunks::<6>()
                .0
                .iter()
                .map(|s| {
                    (
                        u16::from_be_bytes([s[0], s[1]]),
                        u32::from_be_bytes([s[2], s[3], s[4], s[5]]),
                    )
                })
                .collect();
            *seen.borrow_mut() = Some(settings);
        })
    };
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_lazy();
    channel.state(true);
    for _ in 0..500 {
        if seen.borrow().is_some() {
            break;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    drop(channel);
    drop(reading);
    seen.take().expect("the client sent its settings")
}

/// The client turns server push off, as gRPC C++ and tonic do: gRPC has no
/// use for it.
#[test]
fn the_client_disables_server_push() {
    rt::test(|| async {
        let settings = first_settings().await;
        assert!(
            settings.contains(&(ENABLE_PUSH, 0)),
            "SETTINGS_ENABLE_PUSH = 0 in {settings:?}"
        );
    });
}

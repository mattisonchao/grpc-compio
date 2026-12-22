//! Error paths of public APIs that other tests reach only on their happy
//! side: service configs with fields of the wrong type, their errors
//! printed into a writer that fails, method lookups by odd paths, targets
//! with odd schemes and bracketed hosts, streaming calls that fail before
//! their first message, channelz lookups of ids it doesn't know, and
//! sockets that can't bind or connect.

use std::fmt::{self, Write as _};
use std::net::SocketAddr;

use futures_util::stream;
use grpc_compio::channelz::Channelz;
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt::{self, SocketOptions, TcpListener, TcpStream};
use grpc_compio::server::{Listener, ListenerOptions, Routes, Server};
use grpc_compio::{Code, Request};

/// Fails the `n`th write (from 0).
struct FailingAt(usize);

impl fmt::Write for FailingAt {
    fn write_str(&mut self, _: &str) -> fmt::Result {
        if self.0 == 0 {
            return Err(fmt::Error);
        }
        self.0 -= 1;
        Ok(())
    }
}

/// Prints `value` into writers that fail at each write in turn: every one
/// of them ends the printing with an error.
fn fails_at_every_write(value: &dyn fmt::Display) {
    let writes = (0..256)
        .find(|&n| write!(FailingAt(n), "{value}").is_ok())
        .expect("printing ends");
    for n in 0..writes {
        assert!(write!(FailingAt(n), "{value}").is_err(), "write {n}");
    }
}

fn method_config(policy: &str) -> String {
    format!(r#"{{"methodConfig": [{{"name": [{{"service": "s.S"}}], {policy}}}]}}"#)
}

#[test]
fn service_config_fields_of_the_wrong_type_are_errors() {
    let bad = [
        method_config(r#""hedgingPolicy": 5"#),
        method_config(r#""hedgingPolicy": {"maxAttempts": 2, "hedgingDelay": 7}"#),
        method_config(
            r#""hedgingPolicy": {"maxAttempts": 2, "hedgingDelay": "1s", "nonFatalStatusCodes": 3}"#,
        ),
        r#"{"retryThrottling": []}"#.to_owned(),
        r#"{"retryThrottling": {"maxTokens": "ten", "tokenRatio": 0.1}}"#.to_owned(),
        r#"{"retryThrottling": {"maxTokens": 10, "tokenRatio": "a tenth"}}"#.to_owned(),
    ];
    for json in &bad {
        let err = json.parse::<ServiceConfig>().unwrap_err();
        assert!(!err.to_string().is_empty(), "{json}");
    }
    // Several fields wrong at once: the error names each, and printing it
    // stops at a writer that fails.
    let err = r#"{"retryThrottling": {"maxTokens": "ten", "tokenRatio": "a tenth"},
        "methodConfig": [{"name": [{"service": "s.S"}], "timeout": 5, "waitForReady": "yes"}]}"#
        .parse::<ServiceConfig>()
        .unwrap_err();
    fails_at_every_write(&err);
}

#[test]
fn method_lookups_by_paths_without_a_method() {
    let config = r#"{"methodConfig": [{"name": [{"service": "s.S"}], "timeout": "1s"}]}"#
        .parse::<ServiceConfig>()
        .unwrap();
    assert!(config.method_config("/s.S/M").is_some());
    // No second slash, or no leading one: no service to fall back to.
    assert!(config.method_config("/s.S").is_none());
    assert!(config.method_config("s.S/M").is_none());
}

#[test]
fn targets_with_odd_schemes_and_bracketed_hosts() {
    // A scheme may hold `+`, `-` and `.`; one no resolver knows falls back
    // to the default scheme (DNS), with the whole target as its name.
    assert!(Channel::from_target("my+scheme-v1.2://host:1").is_ok());
    // A passthrough target's host must be host[:port], [v6] or [v6]:port.
    for bad in [
        "passthrough:///[::1",
        "passthrough:///[::1]80",
        "passthrough:///[::1]:port",
    ] {
        assert!(Channel::from_target(bad).is_err(), "{bad}");
    }
    assert!(Channel::from_target("passthrough:///[::1]:80").is_ok());
    assert!(Channel::from_target("passthrough:///[::1]").is_ok());
}

/// A port nothing listens on.
async fn closed_port() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    listener.local_addr().unwrap()
}

/// A server that serves nothing: every call is UNIMPLEMENTED.
async fn empty_server() -> SocketAddr {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Server::builder().add_routes(Routes::default());
    rt::spawn(router.serve_with_listener(listener, std::future::pending())).detach();
    addr
}

type Codec = ProstCodec<(), ()>;

#[test]
fn streaming_calls_that_fail_before_their_first_message() {
    rt::test(|| async {
        // Nothing listens: each kind of call fails as it opens its stream.
        let refused = closed_port().await;
        let client = Client::new(
            Endpoint::from_shared(format!("http://{refused}"))
                .unwrap()
                .connect_lazy(),
        );
        let status = client
            .client_streaming(Request::new(stream::iter([()])), "/s.S/C", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        let status = client
            .server_streaming(Request::new(()), "/s.S/S", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        let status = client
            .streaming(Request::new(stream::iter([()])), "/s.S/B", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);

        // A server that answers with trailers only: the response head is
        // the call's status.
        let addr = empty_server().await;
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        let status = Client::new(channel.clone())
            .server_streaming(Request::new(()), "/s.S/S", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unimplemented);

        // A request over the client's limit fails before it is sent.
        let small = Client::new(channel).max_encoding_message_size(1);
        let status = small
            .server_streaming(
                Request::new(vec![7u8; 64]),
                "/s.S/S",
                ProstCodec::<Vec<u8>, ()>::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::ResourceExhausted);
    });
}

#[test]
fn channelz_knows_nothing_of_ids_it_never_gave() {
    rt::test(|| async {
        let channelz = Channelz::new();
        assert!(channelz.subchannel_info(12345).await.is_none());
        assert!(channelz.socket_info(12345).await.is_none());
        assert!(channelz.server_sockets(12345, 0, 0).is_none());
    });
}

#[test]
fn sockets_that_cant_bind_or_connect() {
    rt::test(|| async {
        // An address no interface here has (TEST-NET-1).
        let elsewhere: SocketAddr = "192.0.2.1:0".parse().unwrap();
        assert!(
            TcpListener::bind_with_socket_options(elsewhere, SocketOptions::default())
                .await
                .is_err()
        );
        let refused = closed_port().await;
        assert!(
            TcpStream::connect_with_socket_options(refused, SocketOptions::default())
                .await
                .is_err()
        );
    });
}

//! The server's QUIC glue for h3, driven directly: the parts h3's server
//! never uses (it opens no request streams), and the STOP_SENDING watch
//! once its stream is gone or busy.

use std::future::poll_fn;

use compio::quic::h3::proto::frame::Frame;
use compio::quic::h3::quic::{BidiStream, OpenStreams, SendStream as _};

use super::*;
use crate::rt;

/// The server's and the client's QUIC endpoints.
type Endpoints = (compio::quic::Endpoint, compio::quic::Endpoint);

/// A QUIC connection over loopback: the server's end and the client's,
/// and their endpoints.
async fn pair() -> (Connection, Connection, Endpoints) {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let der = cert.der().clone();
    let key = rustls::pki_types::PrivateKeyDer::try_from(signing_key.serialize_der()).unwrap();
    let mut server_tls =
        rustls::ServerConfig::builder_with_provider(crate::transport::tls::provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![der.clone()], key)
            .unwrap();
    server_tls.alpn_protocols = vec![b"x".to_vec()];
    let mut roots = rustls::RootCertStore::empty();
    roots.add(der).unwrap();
    let mut client_tls =
        rustls::ClientConfig::builder_with_provider(crate::transport::tls::provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
    client_tls.alpn_protocols = vec![b"x".to_vec()];
    let server = compio::quic::ServerBuilder::new_with_rustls_server_config(server_tls)
        .bind("127.0.0.1:0")
        .await
        .unwrap();
    let addr = server.local_addr().unwrap();
    let accepted = rt::spawn(async move {
        let incoming = server.wait_incoming().await.unwrap();
        let connection = incoming.await.unwrap();
        (connection, server)
    });
    let client = compio::quic::ClientBuilder::new_with_rustls_client_config(client_tls)
        .bind("127.0.0.1:0")
        .await
        .unwrap();
    let to_server = client
        .connect(addr, "localhost", None)
        .unwrap()
        .await
        .unwrap();
    let (to_client, server) = accepted.await.unwrap();
    (to_client, to_server, (server, client))
}

/// A stream the server opens itself works as a request stream does: it
/// sends one write at a time, finishes, and stops the peer's sending. The
/// opener is the connection.
#[test]
fn a_stream_the_server_opens_sends_and_stops() {
    rt::test(|| async {
        let (to_client, to_server, _endpoints) = pair().await;
        let quic = H3Quic::new(to_client.clone());
        let mut opener = <H3Quic as compio::quic::h3::quic::Connection<Bytes>>::opener(&quic);
        let mut bidi: H3Bidi<Bytes> =
            poll_fn(|cx| OpenStreams::<Bytes>::poll_open_bidi(&mut opener, cx))
                .await
                .unwrap();
        let id = compio::quic::h3::quic::SendStream::<Bytes>::send_id(&bidi);
        assert_eq!(id, quic::RecvStream::recv_id(&bidi));
        bidi.send_data(Frame::Data(Bytes::from_static(b"one")))
            .unwrap();
        // One write at a time.
        assert!(
            bidi.send_data(Frame::Data(Bytes::from_static(b"two")))
                .is_err()
        );
        poll_fn(|cx| bidi.poll_ready(cx)).await.unwrap();
        poll_fn(|cx| compio::quic::h3::quic::SendStream::<Bytes>::poll_finish(&mut bidi, cx))
            .await
            .unwrap();
        quic::RecvStream::stop_sending(&mut bidi, 0x100);
        let (send, _recv) = bidi.split();
        assert_eq!(send.send_id(), id);
        // The client sees the stream: the server's bytes, then its end.
        let (_, mut recv) = to_server.accept_bi().await.unwrap();
        let mut got = Vec::new();
        while let Some(chunk) = poll_fn(|cx| quic::RecvStream::poll_data(&mut recv, cx))
            .await
            .unwrap()
        {
            got.extend_from_slice(&chunk);
        }
        assert!(got.ends_with(b"one"), "{got:?}");
    });
}

/// The STOP_SENDING watch says nothing once its stream has gone, or while
/// the stream is busy sending.
#[test]
fn the_stop_watch_is_quiet_once_its_stream_is_gone_or_busy() {
    rt::test(|| async {
        let (to_client, _to_server, _endpoints) = pair().await;
        let mut quic = H3Quic::new(to_client.clone());
        let bidi: H3Bidi<Bytes> = poll_fn(|cx| OpenStreams::<Bytes>::poll_open_bidi(&mut quic, cx))
            .await
            .unwrap();
        let (stopped, _reset) = quic.claim(bidi.send.id).unwrap();
        assert!(quic.claim(bidi.send.id).is_none(), "claimed once");
        let busy = bidi.send.stream.borrow_mut();
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(stopped.poll(&mut cx).is_pending());
        drop(busy);
        drop(bidi);
        assert!(
            poll_fn(|cx| Poll::Ready(stopped.poll(cx)))
                .await
                .is_pending()
        );
    });
}

/// The RESET_STREAM watch says nothing while its stream is busy (h3 reading
/// it), or once the stream has gone.
#[test]
fn the_reset_watch_is_quiet_once_its_stream_is_gone_or_busy() {
    rt::test(|| async {
        let (to_client, _to_server, _endpoints) = pair().await;
        let mut quic = H3Quic::new(to_client.clone());
        let bidi: H3Bidi<Bytes> = poll_fn(|cx| OpenStreams::<Bytes>::poll_open_bidi(&mut quic, cx))
            .await
            .unwrap();
        let (_stopped, reset) = quic.claim(bidi.send.id).unwrap();
        let busy = bidi.recv.0.borrow_mut();
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(reset.poll(&mut cx).is_pending(), "busy");
        drop(busy);
        drop(bidi);
        assert!(reset.poll(&mut cx).is_pending(), "gone");
    });
}

/// h3 polls the accepts each time the connection's task wakes, for every
/// call; the client opens its unidirectional streams only at the start.
/// compio-quic holds one waker per accept, not one per poll (the soak's
/// leak, #51), and a request stream the client opens later still arrives.
#[test]
fn accepts_polled_while_the_client_opens_nothing_hold_one_waker() {
    use std::sync::Arc;

    use crate::transport::http3::accept_gate::tests::{Task, held};

    rt::test(|| async {
        let (to_client, to_server, _endpoints) = pair().await;
        let mut quic = H3Quic::new(to_client);
        let task = Arc::new(Task::default());
        let waker = std::task::Waker::from(task.clone());
        let mut cx = Context::from_waker(&waker);
        for _ in 0..1000 {
            let polled = quic::Connection::<Bytes>::poll_accept_recv(&mut quic, &mut cx);
            assert!(polled.is_pending());
            let polled = quic::Connection::<Bytes>::poll_accept_bidi(&mut quic, &mut cx);
            assert!(polled.is_pending());
        }
        assert!(held(&task) <= 2, "{} wakers held", held(&task));
        let queued = {
            let accepts = quic.accepts.borrow();
            (accepts.recv.queued(), accepts.bidi.queued())
        };
        assert!(
            queued.0 <= 1 && queued.1 <= 1,
            "one gate waker each: {queued:?}"
        );

        let (mut send, _recv) = to_server.open_bi().unwrap();
        compio::io::AsyncWrite::write(&mut send, b"x".to_vec())
            .await
            .0
            .unwrap();
        let accepted =
            poll_fn(|cx| quic::Connection::<Bytes>::poll_accept_bidi(&mut quic, cx)).await;
        assert!(accepted.is_ok());

        // A gated accept still hears of the connection closing.
        to_server.close(VarInt::from_u32(0), b"");
        let accepted =
            poll_fn(|cx| quic::Connection::<Bytes>::poll_accept_bidi(&mut quic, cx)).await;
        assert!(accepted.is_err(), "closed");
    });
}

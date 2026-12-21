//! The limits each side announces in SETTINGS, and frames over the peer's max frame size.

use super::*;

#[test]
fn the_server_announces_16_kib_of_metadata_by_default() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let (io, theirs) = raw_client(server.addr).await;
        drop(io);
        assert_eq!(setting(&theirs, MAX_HEADER_LIST_SIZE), Some(16 * 1024));
        // HTTP/2's own defaults go unsaid.
        assert_eq!(setting(&theirs, HEADER_TABLE_SIZE), None);
        assert_eq!(setting(&theirs, MAX_FRAME_SIZE), None);
        server.shutdown().await;
    });
}

#[test]
fn the_server_announces_its_limits_as_set() {
    rt::test(|| async {
        let builder = Server::builder()
            .http2_max_header_list_size(4096)
            .http2_header_table_size(1024)
            .max_frame_size(32 * 1024);
        let server = start(Svc::default(), builder).await;
        let (io, theirs) = raw_client(server.addr).await;
        drop(io);
        assert_eq!(setting(&theirs, MAX_HEADER_LIST_SIZE), Some(4096));
        assert_eq!(setting(&theirs, HEADER_TABLE_SIZE), Some(1024));
        assert_eq!(setting(&theirs, MAX_FRAME_SIZE), Some(32 * 1024));
        server.shutdown().await;
    });
}

#[test]
fn a_frame_size_outside_http2s_range_is_moved_into_it() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder().max_frame_size(1)).await;
        let (io, theirs) = raw_client(server.addr).await;
        drop(io);
        assert_eq!(setting(&theirs, MAX_FRAME_SIZE), Some(16 * 1024));
        server.shutdown().await;
        let server = start(Svc::default(), Server::builder().max_frame_size(u32::MAX)).await;
        let (io, theirs) = raw_client(server.addr).await;
        drop(io);
        assert_eq!(setting(&theirs, MAX_FRAME_SIZE), Some((1 << 24) - 1));
        server.shutdown().await;
    });
}

#[test]
fn the_channel_announces_its_limits() {
    rt::test(|| async {
        let (addr, accepted) = raw_server().await;
        let c = client(endpoint(addr));
        rt::spawn(async move {
            let _ = echo(&c, 0, 0, 0).await;
        })
        .detach();
        let (_io, theirs) = accepted.await.unwrap();
        assert_eq!(setting(&theirs, MAX_HEADER_LIST_SIZE), Some(16 * 1024));
        assert_eq!(setting(&theirs, HEADER_TABLE_SIZE), None);
        assert_eq!(setting(&theirs, MAX_FRAME_SIZE), None);

        let (addr, accepted) = raw_server().await;
        let c = client(
            endpoint(addr)
                .http2_max_header_list_size(4096)
                .http2_header_table_size(1024)
                .max_frame_size(32 * 1024),
        );
        rt::spawn(async move {
            let _ = echo(&c, 0, 0, 0).await;
        })
        .detach();
        let (_io, theirs) = accepted.await.unwrap();
        assert_eq!(setting(&theirs, MAX_HEADER_LIST_SIZE), Some(4096));
        assert_eq!(setting(&theirs, HEADER_TABLE_SIZE), Some(1024));
        assert_eq!(setting(&theirs, MAX_FRAME_SIZE), Some(32 * 1024));
    });
}

// The frame size.

/// A frame of an unknown type, which HTTP/2 says to ignore, `len` long.
fn unknown_frame(len: usize) -> Vec<u8> {
    frame(0xfa, 0, 0, &vec![0u8; len])
}

#[test]
fn the_server_drops_a_client_that_sends_a_frame_over_its_size() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let (mut io, _) = raw_client(server.addr).await;
        send(&mut io, &unknown_frame(20_000)).await;
        // It closes with the frame's payload unread.
        assert_closed_over(&mut io, FRAME_SIZE_ERROR).await;
        drop(io);
        server.shutdown().await;
    });
}

#[test]
fn the_server_takes_frames_up_to_its_max_frame_size() {
    rt::test(|| async {
        let builder = Server::builder().max_frame_size(32 * 1024);
        let server = start(Svc::default(), builder).await;
        let (mut io, _) = raw_client(server.addr).await;
        let mut bytes = unknown_frame(20_000);
        bytes.extend(frame(PING, 0, 0, b"12345678"));
        send(&mut io, &bytes).await;
        let pong = until(&mut io, PING).await.expect("the PING's answer");
        assert_eq!((pong.flags, &pong.payload[..]), (ACK, &b"12345678"[..]));
        drop(io);
        server.shutdown().await;
    });
}

#[test]
fn the_channel_drops_a_server_that_sends_a_frame_over_its_size() {
    rt::test(|| async {
        for (max, dropped) in [(None, true), (Some(32 * 1024), false)] {
            let (addr, accepted) = raw_server().await;
            let c = client(endpoint(addr).max_frame_size(max));
            let calling = rt::spawn(async move { echo(&c, 0, 0, 0).await });
            let (mut io, _) = accepted.await.unwrap();
            // The request, then a big frame and a PING.
            until(&mut io, HEADERS).await.expect("the request");
            let mut bytes = unknown_frame(20_000);
            bytes.extend(frame(PING, 0, 0, b"12345678"));
            send(&mut io, &bytes).await;
            if dropped {
                // It may close with our PING unread.
                assert_closed_over(&mut io, FRAME_SIZE_ERROR).await;
                let status = calling.await.unwrap().unwrap_err();
                assert_eq!(status.code(), Code::Unavailable, "{status:?}");
            } else {
                let pong = until(&mut io, PING).await.expect("the PING's answer");
                assert_eq!(pong.flags, ACK);
            }
        }
    });
}

// Metadata the server receives.

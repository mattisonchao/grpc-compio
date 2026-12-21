//! The connection limit: connections past it are closed until one ends, and a full server still shuts down.

use super::*;

#[test]
fn connections_past_the_limit_are_closed_until_one_ends() {
    rt::test(|| async {
        let server = common::start(echo(), Server::builder().max_connections(2)).await;
        let mut a = connect(server.addr).await;
        let mut b = connect(server.addr).await;
        let hi = || framed(b"hi");
        assert_eq!(
            call(&mut a, request(&path("Echo"), &[]), hi()).await.code(),
            Code::Ok
        );
        assert_eq!(
            call(&mut b, request(&path("Echo"), &[]), hi()).await.code(),
            Code::Ok
        );

        // The third is closed at accept, before HTTP/2 starts.
        assert_eq!(call_on_new_connection(server.addr).await, None);
        assert_eq!(call_on_new_connection(server.addr).await, None);
        // The two served go on.
        assert_eq!(
            call(&mut a, request(&path("Echo"), &[]), hi()).await.code(),
            Code::Ok
        );

        // Once one closes, a new connection is served again.
        drop(a);
        let until = rt::now() + Duration::from_secs(5);
        loop {
            match call_on_new_connection(server.addr).await {
                Some(code) => break assert_eq!(code, Code::Ok),
                None if rt::now() < until => rt::sleep(Duration::from_millis(10)).await,
                None => panic!("no connection served after one closed"),
            }
        }
        assert_eq!(
            call(&mut b, request(&path("Echo"), &[]), hi()).await.code(),
            Code::Ok
        );
        server.shutdown().await;
    });
}

#[test]
fn a_full_server_still_shuts_down() {
    rt::test(|| async {
        let server = common::start(echo(), Server::builder().max_connections(1)).await;
        let mut a = connect(server.addr).await;
        let answer = call(&mut a, request(&path("Echo"), &[]), framed(b"hi")).await;
        assert_eq!(answer.code(), Code::Ok);
        assert_eq!(call_on_new_connection(server.addr).await, None);
        // GOAWAY reaches the connection it serves; the server returns.
        rt::timeout(Duration::from_secs(5), server.shutdown())
            .await
            .expect("shutdown with a full server");
    });
}

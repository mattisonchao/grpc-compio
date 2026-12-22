//! Steering on and off: calls move to a steered connection after the first hint, and fall back to the ordinary connection.

use super::*;

#[test]
fn calls_move_to_a_steered_connection_after_the_first_hint() {
    rt::test(|| async {
        let front = Front::start(3, plain, &[]).await;
        let channel = channel(&front, 1);
        let c = Client::new(channel.clone());
        // The first call takes the ordinary connection, to slot 0, and
        // learns that slot 2 owns the key.
        let first = call(&c, 2, 0).await.unwrap();
        assert_eq!((first.slot, first.hint), (0, Some(2)));
        assert_eq!(channel.cached_slot(RouteKey::from(2)), Some(SlotId::new(2)));
        // Soon its calls go on a connection steered to slot 2.
        let steered = until_steered(&c, 2).await;
        assert_eq!(steered.slot, 2);
        for _ in 0..5 {
            assert_eq!(call(&c, 2, 0).await.unwrap(), steered);
        }
        assert_eq!(front.connects(), [2], "one CONNECT, to slot 2");
        assert_eq!(
            (front.open(2), front.peak(2)),
            (1, 1),
            "one steered connection"
        );
        let line = front.seen.borrow().connects[0].clone();
        let port = front.addr.port();
        assert_eq!(line, format!("CONNECT slot-2:{port} HTTP/1.1"));
        // A call without a key, and one for a key not yet learned, still
        // take the ordinary connection.
        let other = call(&c, 1, 0).await.unwrap();
        assert_eq!(
            (other.slot, other.hint, other.conn),
            (0, Some(1), first.conn)
        );
        assert_eq!(front.seen.borrow().ordinary, 1);
        channel.shutdown();
        front.stop().await;
    });
}

#[test]
fn a_reply_naming_another_slot_stops_steering_to_it() {
    rt::test(|| async {
        // Slot 5 is past the server's slots: it serves the steered
        // connection on slot 0, and says so.
        let front = Front::start(1, plain, &[(5, Answer::ServeOn(0))]).await;
        let channel = channel(&front, 1);
        let c = Client::new(channel.clone());
        let ordinary = call(&c, 5, 0).await.unwrap();
        assert_eq!(ordinary.hint, Some(5));
        rt::timeout(Duration::from_secs(5), async {
            while front.connects().is_empty() {
                call(&c, 5, 0).await.unwrap();
                rt::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a steered dial to slot 5");
        // Calls for slot 5 stay on the ordinary connection, and the
        // channel doesn't dial slot 5 again and again.
        for _ in 0..30 {
            let answered = call(&c, 5, 0).await.unwrap();
            assert_eq!(answered.conn, ordinary.conn, "the ordinary connection");
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(front.connects(), [5]);
        channel.shutdown();
        front.stop().await;
    });
}

#[test]
fn a_failed_steered_connection_falls_back_to_the_ordinary_connection() {
    rt::test(|| async {
        let front = Front::start(3, plain, &[(1, Answer::Refuse)]).await;
        let channel = channel(&front, 1);
        let c = Client::new(channel.clone());
        let first = call(&c, 1, 0).await.unwrap();
        for _ in 0..30 {
            let started = rt::now();
            let answered = call(&c, 1, 0).await.unwrap();
            assert!(rt::now() - started < Duration::from_secs(1), "never waits");
            assert_eq!(answered.conn, first.conn, "the ordinary connection");
            rt::sleep(Duration::from_millis(10)).await;
        }
        // Slot 1 is backed off: a refused dial isn't retried at once.
        let connects = front.connects();
        assert!(
            !connects.is_empty() && connects.len() <= 2 && connects.iter().all(|&k| k == 1),
            "{connects:?}"
        );
        // Other slots are steered as usual.
        call(&c, 2, 0).await.unwrap();
        let steered = until_steered(&c, 2).await;
        assert_eq!(steered.slot, 2);
        assert_ne!(steered.conn, first.conn);
        channel.shutdown();
        front.stop().await;
    });
}

#[test]
fn a_steering_reply_other_than_200_fails_the_steered_connection() {
    rt::test(|| async {
        // The wire spec: anything but `200` is a failed connection, even
        // another 2xx.
        let front = Front::start(2, plain, &[(1, Answer::NoContent)]).await;
        let channel = channel(&front, 1);
        let c = Client::new(channel.clone());
        let first = call(&c, 1, 0).await.unwrap();
        assert_eq!((first.slot, first.hint), (0, Some(1)));
        // Calls for slot 1 ask for a steered connection, which the 204
        // fails: they stay on the ordinary connection.
        rt::timeout(Duration::from_secs(10), async {
            while front.connects().is_empty() {
                let answered = call(&c, 1, 0).await.unwrap();
                assert_eq!(answered.conn, first.conn, "the ordinary connection");
                rt::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a steering request for slot 1");
        for _ in 0..5 {
            let answered = call(&c, 1, 0).await.unwrap();
            assert_eq!(answered.conn, first.conn, "the ordinary connection");
        }
        assert!(
            front.connects().iter().all(|&k| k == 1),
            "{:?}",
            front.connects()
        );
        assert_eq!(front.open(1), 0, "no connection steered to slot 1");
        channel.shutdown();
        front.stop().await;
    });
}

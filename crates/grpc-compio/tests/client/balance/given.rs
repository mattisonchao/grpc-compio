//! `Channel::balance_channel`: endpoints inserted, replaced and removed
//! through its sender.

use super::*;

#[test]
fn inserted_endpoints_share_the_calls_and_removed_ones_leave() {
    rt::test(|| async {
        let backends = [backend(1).await, backend(2).await, backend(3).await];
        let (channel, endpoints) = Channel::balance_channel::<i64>(8);
        let c = Client::new(channel.clone());
        for (id, b) in [1, 2].into_iter().zip(&backends) {
            endpoints
                .send(Change::Insert(id, endpoint(b.addr)))
                .await
                .unwrap();
        }
        until_all_answer(&c, &[1, 2]).await;
        // Round robin: half each.
        let counts = spread(&c, 20).await;
        assert_eq!(counts, BTreeMap::from([(1, 10), (2, 10)]));
        // A third joins, the first leaves.
        endpoints
            .try_send(Change::Insert(3, endpoint(backends[2].addr)))
            .unwrap();
        endpoints.try_send(Change::Remove(1)).unwrap();
        until_all_answer(&c, &[2, 3]).await;
        // Inserting a key again replaces its endpoint.
        endpoints
            .try_send(Change::Insert(3, endpoint(backends[0].addr)))
            .unwrap();
        until_all_answer(&c, &[1, 2]).await;
        // Removing a key that isn't there changes nothing.
        endpoints.try_send(Change::Remove(7)).unwrap();
        until_all_answer(&c, &[1, 2]).await;
        channel.close();
        for b in backends {
            b.shutdown().await;
        }
    });
}

#[test]
fn calls_wait_for_the_first_endpoint() {
    rt::test(|| async {
        let b1 = backend(1).await;
        let (channel, endpoints) = Channel::balance_channel::<&str>(1);
        let c = Client::new(channel.clone());
        // Nothing inserted yet: a call waits, until its deadline.
        let mut req = Request::new(Num { value: 0 });
        req.set_timeout(Duration::from_millis(50));
        let err = who_with(&c, req).await.unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded, "{err:?}");
        // A call waiting when the first endpoint comes goes to it.
        let waiting = rt::spawn({
            let c = c.clone();
            async move { who(&c).await }
        });
        rt::sleep(Duration::from_millis(10)).await;
        endpoints
            .try_send(Change::Insert("b1", endpoint(b1.addr)))
            .unwrap();
        assert_eq!(waiting.await.unwrap().unwrap(), 1);
        // With every endpoint removed, calls fail.
        endpoints.try_send(Change::Remove("b1")).unwrap();
        rt::sleep(Duration::from_millis(10)).await;
        let err = who(&c).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        channel.close();
        b1.shutdown().await;
    });
}

#[test]
fn the_sender_fails_once_the_channel_is_gone() {
    rt::test(|| async {
        let (channel, endpoints) = Channel::balance_channel::<u8>(1);
        let second = endpoints.clone();
        assert!(!endpoints.is_closed());
        assert!(format!("{endpoints:?}").contains("closed: false"));
        assert!(format!("{channel:?}").contains("balance_channel"));
        drop(channel);
        assert!(second.is_closed());
        let change = Change::Insert(1, Endpoint::from_static("http://10.0.0.1:1"));
        let err = endpoints.send(change).await.unwrap_err();
        assert_eq!(err.to_string(), "the balanced channel is gone");
        assert!(matches!(err.0, Change::Insert(1, _)));
        assert!(matches!(
            second.try_send(Change::Remove(1)),
            Err(SendError(Change::Remove(1)))
        ));
    });
}

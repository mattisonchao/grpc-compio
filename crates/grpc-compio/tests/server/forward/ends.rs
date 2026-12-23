//! How forwarded calls end: the owner going away mid-stream, an owner that
//! can't be reached, the client's deadline and cancellation, and the
//! owner's own authentication.

use super::*;

use grpc_compio::server::RequestHead;

/// An owner that goes away mid-stream fails the forwarded call
/// `UNAVAILABLE`, after the messages that came; one that can't be reached
/// fails it at once.
#[test]
fn an_owner_gone_mid_stream_fails_the_call() {
    rt::test(|| async move {
        let seen = Arc::new(Seen::default());
        let (owner, front, client) = pair(RemoteCalls::Forward, &seen).await;
        let mut endless = client
            .server_streaming(keyed(Msg::default()), "/fw.Svc/Endless", Codec::default())
            .await
            .unwrap()
            .into_inner();
        for i in 0..3 {
            assert_eq!(endless.message().await.unwrap().unwrap().value, i);
        }
        owner.shutdown_with_grace(Duration::ZERO);
        owner.await.unwrap();
        let status = loop {
            match endless.message().await {
                Ok(Some(_)) => continue,
                Ok(None) => panic!("the stream ended OK"),
                Err(status) => break status,
            }
        };
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");

        // The owner's port is closed now.
        let status = client
            .unary(keyed(text("x")), "/fw.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        client.inner().close();
        stop([front]).await;
    });
}

/// The client's deadline goes to the owner as the time left, and ends the
/// call there too; a client that cancels cancels the call at the owner.
#[test]
fn deadline_and_cancellation_reach_the_owner() {
    rt::test(|| async move {
        let seen = Arc::new(Seen::default());
        let (owner, front, client) = pair(RemoteCalls::Forward, &seen).await;
        let mut req = keyed(text("x"));
        req.set_timeout(Duration::from_millis(500));
        let status = client
            .unary(req, "/fw.Svc/Hold", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
        let left = seen.left.lock().unwrap().expect("the owner had a deadline");
        assert!(left <= Duration::from_millis(500), "{left:?}");
        assert!(!left.is_zero());
        Seen::reach(&seen.gone, 1).await;

        let held = client.clone();
        let task = rt::spawn(async move {
            let _ = held
                .unary(keyed(text("x")), "/fw.Svc/Hold", Codec::default())
                .await;
        });
        Seen::reach(&seen.started, 2).await;
        drop(task);
        Seen::reach(&seen.gone, 2).await;

        client.inner().close();
        stop([front, owner]).await;
    });
}

/// The owner authenticates a forwarded call as any other: the client's
/// credentials pass through, and what the front server let through counts
/// for nothing.
#[test]
fn the_owner_authenticates_forwarded_calls() {
    rt::test(|| async move {
        let seen = Arc::new(Seen::default());
        let owner = serve("owner", To(None), &seen, |server| {
            server.authenticate(async |head: &mut RequestHead<'_>| {
                match head.headers().get("authorization") {
                    Some(token) if token == "Bearer good" => Ok(()),
                    _ => Err(Status::unauthenticated("bad token")),
                }
            })
        })
        .await;
        let to = To(Some(target(owner.local_addrs()[0])));
        let front = serve("front", to, &seen, |server| {
            server
                .remote_calls(RemoteCalls::Forward)
                .authenticate(async |_head: &mut RequestHead<'_>| Ok(()))
        })
        .await;
        let client = client_of(&front);
        let with = |token: &str| {
            let mut req = keyed(text("t"));
            req.metadata_mut()
                .insert("authorization", token.parse().unwrap());
            client.unary(req, "/fw.Svc/Echo", Codec::default())
        };
        let ok = with("Bearer good").await.unwrap();
        assert_eq!(ok.into_inner().text, "owner:t");
        let refused = with("Bearer bad").await.unwrap_err();
        assert_eq!(refused.code(), Code::Unauthenticated, "{refused:?}");
        assert_eq!(refused.message(), "bad token");
        client.inner().close();
        stop([front, owner]).await;
    });
}

/// Hands every key to slot 1, which says another server owns it.
#[derive(Clone)]
struct ViaSlotOne {
    me: u32,
    to: RemoteTarget,
}

impl Placement for ViaSlotOne {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        match self.me {
            1 => Lookup::Remote(self.to.clone()),
            _ => Lookup::Slot(SlotId::new(1)),
        }
    }
}

/// A call handed to another slot of the front server, whose placement says
/// another server owns the key, is forwarded from that slot.
#[test]
fn a_call_handed_to_another_slot_is_forwarded_from_there() {
    rt::test(|| async move {
        let seen = Arc::new(Seen::default());
        let owner = serve("owner", To(None), &seen, |server| server).await;
        let to = target(owner.local_addrs()[0]);
        let (front, addrs) = crate::common::on_own_ports(2, move |slot| {
            let placement = ViaSlotOne {
                me: slot.id().get(),
                to: to.clone(),
            };
            Server::builder()
                .route_by(placement, shard_router)
                .remote_calls(RemoteCalls::Auto)
                .add_service(Svc {
                    who: "front",
                    seen: Arc::new(Seen::default()),
                })
        })
        .await;
        let endpoint = Endpoint::from_shared(format!("http://{}", addrs[0])).unwrap();
        let client = Client::new(endpoint.connect_lazy());
        let reply = client
            .unary(keyed(text("h")), "/fw.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(reply.into_inner().text, "owner:h");
        let status = client
            .unary(opted_in(text("h")), "/fw.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert!(RemoteTarget::from_status(&status).is_some(), "{status:?}");
        client.inner().close();
        crate::common::stop_slots(front).await;
        stop([owner]).await;
    });
}

/// A call that crossed a bridge, whose key the far end's placement says
/// another server owns, is forwarded from the far end.
#[test]
fn a_call_across_a_bridge_is_forwarded_from_its_far_end() {
    rt::test(|| async move {
        let seen = Arc::new(Seen::default());
        let owner = serve("owner", To(None), &seen, |server| server).await;
        let link = grpc_compio::server::ServerBridge::new();
        let far_link = link.clone();
        let to = To(Some(target(owner.local_addrs()[0])));
        let far = Slot::new("far")
            .add_server(move |_slot| {
                Server::builder()
                    .route_by(to.clone(), shard_router)
                    .remote_calls(RemoteCalls::Forward)
                    .bridge(&far_link)
                    .add_service(Svc {
                        who: "far",
                        seen: Arc::new(Seen::default()),
                    })
            })
            .serve();
        far.ready().await.unwrap();
        let front = serve("front", To(None), &seen, move |server| {
            server
                .route(|_req: &grpc_compio::routing::RouteRequest| {
                    grpc_compio::routing::Route::Bridge
                })
                .bridge(&link)
        })
        .await;
        let client = client_of(&front);
        let reply = client
            .unary(keyed(text("b")), "/fw.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(reply.into_inner().text, "owner:b");
        client.inner().close();
        stop([front, far, owner]).await;
    });
}

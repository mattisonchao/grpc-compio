//! A steered call sends its request as is: never copied, and with its own metadata when it falls back.

use super::*;

/// A request extension that counts its copies.
#[derive(Debug)]
struct Copies(Arc<AtomicUsize>);

impl Clone for Copies {
    fn clone(&self) -> Self {
        self.0.fetch_add(1, Ordering::Relaxed);
        Copies(self.0.clone())
    }
}

/// Calls for `key`, if any, with `metadata` and a [`Copies`] counting into
/// `copies`; answers with the metadata the reply echoed.
async fn call_with(
    c: &Client<SlotAwareChannel>,
    key: Option<u64>,
    metadata: &[(&'static str, &'static str)],
    copies: &Arc<AtomicUsize>,
) -> Result<(Answered, MetadataMap), Status> {
    let mut req = Request::new(Msg { value: 0, slot: 0 });
    if let Some(key) = key {
        req.metadata_mut()
            .insert("shard-id", key.to_string().parse().unwrap());
    }
    for &(name, value) in metadata {
        req.metadata_mut().append(name, value.parse().unwrap());
    }
    req.extensions_mut().insert(Copies(copies.clone()));
    let reply = c.unary(req, "/test.Steer/Call", Codec::default()).await?;
    let echoed = reply.metadata().clone();
    let hint = echoed
        .get("compio-owner-slot")
        .map(|v| v.to_str().unwrap().parse().unwrap());
    let reply = reply.into_inner();
    let answered = Answered {
        slot: reply.slot,
        hint,
        conn: reply.value,
    };
    Ok((answered, echoed))
}

/// The channel keeps no copy of a steered call's request for its fallback:
/// neither a steered call nor an ordinary one copies its extensions.
#[test]
fn a_steered_call_never_copies_its_request() {
    rt::test(|| async {
        let front = Front::start(3, plain, &[]).await;
        let channel = channel(&front, 1);
        let c = Client::new(channel.clone());
        call(&c, 2, 0).await.unwrap();
        until_steered(&c, 2).await;
        let steered = Arc::new(AtomicUsize::new(0));
        for _ in 0..10 {
            let (answered, _) = call_with(&c, Some(2), &[], &steered).await.unwrap();
            assert_eq!((answered.slot, answered.hint), (2, None), "steered");
        }
        let ordinary = Arc::new(AtomicUsize::new(0));
        for _ in 0..10 {
            let (answered, _) = call_with(&c, None, &[], &ordinary).await.unwrap();
            assert_eq!(answered.slot, 0, "the ordinary connection");
        }
        assert_eq!(
            steered.load(Ordering::Relaxed),
            0,
            "no copy for the fallback"
        );
        assert_eq!(
            ordinary.load(Ordering::Relaxed),
            0,
            "no copy on the ordinary path"
        );
        channel.shutdown();
        front.stop().await;
    });
}

/// Call credentials that fail with `Unavailable` the next `fail` times
/// they are asked.
#[derive(Clone)]
struct Flaky {
    fail: Arc<AtomicUsize>,
}

impl CallCredentials for Flaky {
    async fn metadata(&self, _info: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
        // One thread asks: a load then a decrement doesn't race.
        if self.fail.load(Ordering::Relaxed) > 0 {
            self.fail.fetch_sub(1, Ordering::Relaxed);
            return Err(Status::unavailable("the token server is down"));
        }
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", "Bearer t".parse().unwrap());
        Ok(metadata)
    }

    fn requires_transport_security(&self) -> bool {
        false
    }
}

#[test]
fn a_steered_call_that_fails_before_it_is_sent_falls_back_with_its_own_metadata() {
    rt::test(|| async {
        let front = Front::start(3, plain, &[]).await;
        let fail = Arc::new(AtomicUsize::new(0));
        let endpoint = Endpoint::from_shared(format!("http://{}", front.addr))
            .unwrap()
            .call_credentials(Flaky { fail: fail.clone() });
        let channel = SlotAwareChannel::new(endpoint).route_by(by_shard);
        let c = Client::new(channel.clone());
        call(&c, 2, 0).await.unwrap();
        let steered = until_steered(&c, 2).await;
        // The steered call's credentials fail, so nothing of it is sent:
        // the ordinary connection takes it, with the call's metadata as it
        // was and the credentials' once.
        fail.store(1, Ordering::Relaxed);
        let copies = Arc::new(AtomicUsize::new(0));
        let many = [("x-many", "one"), ("x-many", "two")];
        let (answered, echoed) = call_with(&c, Some(2), &many, &copies).await.unwrap();
        assert_eq!(fail.load(Ordering::Relaxed), 0, "the steered call failed");
        assert_eq!(
            (answered.slot, answered.hint),
            (0, Some(2)),
            "on the ordinary connection"
        );
        let echoed_many: Vec<&str> = echoed
            .get_all("x-many")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(echoed_many, ["one", "two"]);
        assert_eq!(echoed.get_all("authorization").iter().count(), 1);
        // The next call is steered again.
        let (answered, _) = call_with(&c, Some(2), &[], &copies).await.unwrap();
        assert_eq!(
            (answered.slot, answered.hint, answered.conn),
            (2, None, steered.conn)
        );
        channel.shutdown();
        front.stop().await;
    });
}

/// Call credentials that refuse (`Unauthenticated`) the next `refuse` times
/// they are asked.
#[derive(Clone)]
struct Refusing {
    refuse: Arc<AtomicUsize>,
}

impl CallCredentials for Refusing {
    async fn metadata(&self, _info: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
        if self.refuse.load(Ordering::Relaxed) > 0 {
            self.refuse.fetch_sub(1, Ordering::Relaxed);
            return Err(Status::unauthenticated("no token for this call"));
        }
        Ok(MetadataMap::new())
    }

    fn requires_transport_security(&self) -> bool {
        false
    }
}

/// A steered call whose credentials fail with anything but `Unavailable`
/// fails with that status: no other connection would do better, so it
/// doesn't fall back (and its credentials aren't asked again).
#[test]
fn a_steered_call_whose_credentials_refuse_it_fails_without_falling_back() {
    rt::test(|| async {
        let front = Front::start(3, plain, &[]).await;
        let refuse = Arc::new(AtomicUsize::new(0));
        let endpoint = Endpoint::from_shared(format!("http://{}", front.addr))
            .unwrap()
            .call_credentials(Refusing {
                refuse: refuse.clone(),
            });
        let channel = SlotAwareChannel::new(endpoint).route_by(by_shard);
        let c = Client::new(channel.clone());
        call(&c, 2, 0).await.unwrap();
        let steered = until_steered(&c, 2).await;
        refuse.store(1, Ordering::Relaxed);
        let refused = call(&c, 2, 0).await.unwrap_err();
        assert_eq!(
            refused.code(),
            grpc_compio::Code::Unauthenticated,
            "{refused:?}"
        );
        assert_eq!(refuse.load(Ordering::Relaxed), 0, "asked once, no fallback");
        // The next call is steered again.
        let answered = call(&c, 2, 0).await.unwrap();
        assert_eq!(
            (answered.slot, answered.hint, answered.conn),
            (2, None, steered.conn)
        );
        channel.shutdown();
        front.stop().await;
    });
}

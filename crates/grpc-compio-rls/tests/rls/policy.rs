use super::*;

// --- The rls_experimental policy --------------------------------------------

use grpc_compio::client::__internal::Registry;
use grpc_compio::client::__internal::WithRegistry;
use grpc_compio::client::__internal::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::client::lb::Policy;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio_rls::{RlsPolicy, TargetSubscriber};

/// Hands out one update, then nothing more.
struct OneUpdate(Option<ResolverUpdate>);

impl NameResolver for OneUpdate {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        match self.0.take() {
            Some(update) => Ok(update),
            None => std::future::pending().await,
        }
    }
}

/// Records which targets are subscribed.
#[derive(Clone, Default)]
struct Subscriptions(Rc<RefCell<Vec<String>>>);

struct Subscription(Subscriptions, String);

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut live = (self.0).0.borrow_mut();
        if let Some(i) = live.iter().position(|t| *t == self.1) {
            live.remove(i);
        }
    }
}

impl TargetSubscriber for Subscriptions {
    fn subscribe(&self, target: &str) -> Box<dyn std::any::Any> {
        self.0.borrow_mut().push(target.to_owned());
        Box::new(Subscription(self.clone(), target.to_owned()))
    }
}

impl World {
    /// A balanced channel whose policy is rls_experimental, with a
    /// pick_first child per target over the endpoints under its name.
    fn policy_client(
        &self,
        extra: serde_json::Value,
        subscriptions: &Subscriptions,
    ) -> Client<Channel> {
        let mut lookup = json!({
            "grpcKeybuilders": [{
                "names": [{"service": "test.Svc"}],
                "headers": [{"key": "user", "names": ["x-user"]}],
            }],
            "lookupService": self.rls_addr.to_string(),
            "lookupServiceTimeout": "2s",
        });
        for (k, v) in extra.as_object().unwrap() {
            lookup[k] = v.clone();
        }
        let mut registry = Registry::default();
        registry.register(RlsPolicy::new("service.example.com").subscriber(subscriptions.clone()));
        let config = json!([{"rls_experimental": {
            "routeLookupConfig": lookup,
            "childPolicy": [{"pick_first": {}}],
            "childPolicyConfigTargetFieldName": "target",
        }}]);
        let policy = Policy::from_json_with(&registry, &config.to_string()).unwrap();
        let endpoints = self
            .backends
            .iter()
            .map(|(name, addr)| ResolvedEndpoint::new([*addr]).with_path(vec![Rc::from(*name)]));
        let channel = Channel::balance_with(
            Endpoint::from_static("http://service.example.com"),
            WithRegistry::new(OneUpdate(Some(ResolverUpdate::new(endpoints))), registry),
            policy,
        );
        Client::new(channel)
    }
}

async fn who_on(c: &Client<Channel>, user: &str) -> Result<String, Status> {
    reply_on(c, user).await.map(|r| r.name)
}

async fn reply_on(c: &Client<Channel>, user: &str) -> Result<Reply, Status> {
    let mut request = Request::new(Ask {});
    request
        .metadata_mut()
        .insert("x-user", MetadataValue::try_from(user).unwrap());
    c.unary(
        request,
        "/test.Svc/Who",
        ProstCodec::<Ask, Reply>::default(),
    )
    .await
    .map(Response::into_inner)
}

#[test]
fn the_policy_routes_each_key_to_its_target_child() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("alice", Ok(vec!["a".into()]));
        // The first target has no endpoints: its child fails, the next is used.
        world
            .rls
            .answer("bob", Ok(vec!["nowhere".into(), "b".into()]));
        let subscriptions = Subscriptions::default();
        let c = world.policy_client(json!({}), &subscriptions);
        // The answer's header data goes with the call.
        let reply = reply_on(&c, "alice").await.unwrap();
        assert_eq!(
            (reply.name.as_str(), reply.rls_data.as_str()),
            ("a", "data-for-alice")
        );
        assert_eq!(who_on(&c, "bob").await.unwrap(), "b");
        // Cached: no second lookup.
        assert_eq!(who_on(&c, "alice").await.unwrap(), "a");
        assert_eq!(world.rls.requests_for("alice").len(), 1);
        let mut live = subscriptions.0.borrow().clone();
        live.sort();
        assert_eq!(live, ["a", "b", "nowhere"]);
        world.stop.fire();
    });
}

#[test]
fn the_policy_falls_back_to_the_default_target() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("carol", Err(Code::Unavailable));
        let subscriptions = Subscriptions::default();
        let with_default =
            world.policy_client(json!({"defaultTarget": "fallback"}), &subscriptions);
        assert_eq!(who_on(&with_default, "carol").await.unwrap(), "fallback");
        assert_eq!(*subscriptions.0.borrow(), ["fallback"]);
        let without = world.policy_client(json!({}), &Subscriptions::default());
        let err = who_on(&without, "carol").await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        world.stop.fire();
    });
}

#[test]
fn expired_answers_drop_their_targets() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("dave", Ok(vec!["a".into()]));
        let subscriptions = Subscriptions::default();
        let c = world.policy_client(json!({"maxAge": "1s"}), &subscriptions);
        assert_eq!(who_on(&c, "dave").await.unwrap(), "a");
        assert_eq!(*subscriptions.0.borrow(), ["a"]);
        rt::sleep(Duration::from_secs(3)).await;
        assert!(
            subscriptions.0.borrow().is_empty(),
            "{:?}",
            subscriptions.0.borrow()
        );
        world.stop.fire();
    });
}

#[test]
fn invalid_policy_configs_are_refused() {
    let mut registry = Registry::default();
    registry.register(RlsPolicy::new("h"));
    let lookup =
        json!({"grpcKeybuilders": [{"names": [{"service": "s"}]}], "lookupService": "rls:1"});
    for bad in [
        json!([{"rls_experimental": {"childPolicy": [{"pick_first": {}}], "childPolicyConfigTargetFieldName": "t"}}]),
        json!([{"rls_experimental": {"routeLookupConfig": lookup, "childPolicyConfigTargetFieldName": "t"}}]),
        json!([{"rls_experimental": {"routeLookupConfig": lookup, "childPolicy": [{"no_such_policy": {}}], "childPolicyConfigTargetFieldName": "t"}}]),
    ] {
        assert!(
            Policy::from_json_with(&registry, &bad.to_string()).is_err(),
            "{bad}"
        );
    }
}

/// Each malformed field of the JSON forms, and invalid proto durations,
/// are refused.
#[test]
fn malformed_configs_are_refused() {
    use grpc_compio_rls::RlsConfig;
    use grpc_compio_rls::pb::RouteLookupConfig;

    let good =
        json!({"grpcKeybuilders": [{"names": [{"service": "s"}]}], "lookupService": "rls:1"});
    assert!(RouteLookup::from_json(&good).is_ok());
    let with = |patch: serde_json::Value| {
        let mut config = good.clone();
        for (k, v) in patch.as_object().unwrap() {
            config[k] = v.clone();
        }
        config
    };
    let builder = |patch: serde_json::Value| {
        let mut b = json!({"names": [{"service": "s"}]});
        for (k, v) in patch.as_object().unwrap() {
            b[k] = v.clone();
        }
        with(json!({"grpcKeybuilders": [b]}))
    };
    for bad in [
        json!([]),
        with(json!({"lookupService": 1})),
        with(json!({"grpcKeybuilders": 1})),
        with(json!({"cacheSizeBytes": "lots"})),
        with(json!({"cacheSizeBytes": true})),
        builder(json!({"headers": [{"key": "k", "names": [1]}]})),
        builder(json!({"headers": [{"key": "k", "names": ["n"], "requiredMatch": "yes"}]})),
        builder(json!({"constantKeys": {"k": 1}})),
        builder(json!({"constantKeys": {"": "v"}})),
    ] {
        assert!(RouteLookup::from_json(&bad).is_err(), "{bad}");
    }
    assert!(RouteLookup::from_json(&with(json!({"cacheSizeBytes": "1024"}))).is_ok());

    let proto = |timeout: prost_types::Duration| RouteLookupConfig {
        grpc_keybuilders: Vec::new(),
        lookup_service: "rls:1".to_owned(),
        lookup_service_timeout: Some(timeout),
        ..Default::default()
    };
    for (seconds, nanos) in [(-1, 0), (0, -1), (0, 1_000_000_000)] {
        let err = RouteLookup::from_proto(&proto(prost_types::Duration { seconds, nanos }));
        assert!(err.is_err(), "{seconds}s {nanos}ns");
    }

    let err = RlsConfig::from_json(
        r#"{"childPolicy": [{"pick_first": {}}], "childPolicyConfigTargetFieldName": "t"}"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("routeLookupConfig"), "{err}");
}

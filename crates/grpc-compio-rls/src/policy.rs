//! The `rls_experimental` load-balancing policy: RLS as a policy of the
//! channel's tree, with a child policy per target, as gRPC runs it (and as
//! xDS's route lookup cluster specifier plugin configures it).
//!
//! The policy owns the cache ([`Cache`]) and a child per target the cache
//! names (plus the default target), made from `childPolicy` with the
//! target written into `childPolicyConfigTargetFieldName`. Each child gets
//! the endpoints whose path starts with its target. Calls read the picker
//! the policy publishes: an entry with an answer sends the call to the
//! first of its targets whose child isn't failing; an entry backing off
//! sends it to the default target, or fails it; no entry queues it and
//! asks the policy for a lookup. Lookups run on tasks of their own, on a
//! channel to the lookup service, and hand their answers back to the
//! policy.
//!
//! Pickers and lookup tasks leave needs and answers for the policy and
//! wake it through the channel's [`PolicyWaker`]; it takes them in its
//! timer. An answer's header data goes with each call it routes, in
//! `x-google-rls-data`.

use std::any::Any;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::client::__internal::FieldErrors;
use grpc_compio::client::__internal::{
    BuildContext, ChildManager, EndpointId, EndpointPicker, LbConfig, LoadBalancer, Output,
    PickArgs, PickResult, PickerUpdate, PolicyBuilder, PolicyWaker, Registry, Update, config_of,
};
use grpc_compio::client::lb::{LoadReport, SubchannelState};
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::metadata::{Ascii, MetadataMap, MetadataValue};
use grpc_compio::{Request, Status, rt};
use serde_json::{Map, Value};

use crate::cache::{Answer, Cache, EntryView, Lookup, Pick, Reason, Settings, decide};
use crate::config::RlsConfig;
use crate::keys::KeyMap;
use crate::pb::RouteLookupRequest;
use crate::pb::route_lookup_request::Reason as PbReason;
use crate::pb::route_lookup_service_client::RouteLookupServiceClient;

/// The policy's name in `loadBalancingConfig`.
pub const NAME: &str = "rls_experimental";

/// Keeps a target's resources while a cache entry names it: xDS subscribes
/// the target cluster (gRFC A74), so its child has endpoints.
pub trait TargetSubscriber: 'static {
    /// Starts keeping `target`; dropping the result stops.
    fn subscribe(&self, target: &str) -> Box<dyn Any>;
}

/// The `rls_experimental` policy, for a channel to `host` (the target's
/// authority, the `host` extra key of the key builders). Register it in the
/// channel's [`Registry`].
///
/// ```
/// use grpc_compio::client::__internal::Registry;
/// use grpc_compio_rls::RlsPolicy;
///
/// let mut registry = Registry::default();
/// registry.register(RlsPolicy::new("my-service.example.com"));
/// ```

#[derive(Clone)]
pub struct RlsPolicy {
    host: Rc<str>,
    subscriber: Option<Rc<dyn TargetSubscriber>>,
}

impl std::fmt::Debug for RlsPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RlsPolicy")
            .field("host", &self.host)
            .field("subscriber", &self.subscriber.is_some())
            .finish()
    }
}

impl RlsPolicy {
    /// The policy of a channel to `host`.
    pub fn new(host: impl Into<Rc<str>>) -> Self {
        RlsPolicy {
            host: host.into(),
            subscriber: None,
        }
    }

    /// Has `subscriber` keep each target while the cache names it.
    pub fn subscriber(mut self, subscriber: impl TargetSubscriber) -> Self {
        self.subscriber = Some(Rc::new(subscriber));
        self
    }
}

/// `child_policy` with `field` set to `target` in each entry's config.
fn with_target(child_policy: &[Value], field: &str, target: &str) -> Value {
    Value::Array(
        child_policy
            .iter()
            .map(|entry| {
                let mut entry = entry.clone();
                if let Some(object) = entry.as_object_mut() {
                    for config in object.values_mut() {
                        if let Some(config) = config.as_object_mut() {
                            config.insert(field.to_owned(), Value::String(target.to_owned()));
                        }
                    }
                }
                entry
            })
            .collect(),
    )
}

impl PolicyBuilder for RlsPolicy {
    fn name(&self) -> &'static str {
        NAME
    }

    fn parse_config(
        &self,
        config: &Map<String, Value>,
        path: &str,
        registry: &Registry,
        errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        let rls = match RlsConfig::from_json(&Value::Object(config.clone()).to_string()) {
            Ok(rls) => rls,
            Err(error) => {
                errors.add(path, error.to_string());
                return None;
            }
        };
        // The child policy must make sense for some target.
        let probe = rls
            .route_lookup
            .default_target
            .clone()
            .unwrap_or_else(|| "rls-probe-target".to_owned());
        let children = with_target(
            &rls.child_policy,
            &rls.child_policy_config_target_field_name,
            &probe,
        );
        if let Err(error) = registry.parse(&children) {
            errors.add(&FieldErrors::field(path, "childPolicy"), error.to_string());
            return None;
        }
        Some(Rc::new(Config {
            rls: Rc::new(rls),
            registry: registry.clone(),
            host: self.host.clone(),
            subscriber: self.subscriber.clone(),
        }))
    }
}

#[derive(Clone)]
pub(crate) struct Config {
    rls: Rc<RlsConfig>,
    registry: Registry,
    host: Rc<str>,
    subscriber: Option<Rc<dyn TargetSubscriber>>,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RlsConfig")
            .field("rls", &self.rls)
            .field("host", &self.host)
            .finish_non_exhaustive()
    }
}

impl Config {
    /// The child config of `target`.
    fn child(&self, target: &str) -> Result<Rc<dyn LbConfig>, Status> {
        let list = with_target(
            &self.rls.child_policy,
            &self.rls.child_policy_config_target_field_name,
            target,
        );
        self.registry
            .parse(&list)
            .map_err(|e| Status::unavailable(format!("RLS target {target:?}: {e}")))
    }
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(RlsLb {
            cache: cache_for(&self.rls),
            config: self.clone(),
            children: ChildManager::new(ctx.clone()),
            child_errors: HashMap::new(),
            shared: Rc::new(Shared::new(ctx.waker().clone())),
            lookups: None,
            published: None,
            last_now: None,
            subscriptions: HashMap::new(),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn cache_for(rls: &RlsConfig) -> Cache {
    Cache::new(Settings {
        max_age: rls.route_lookup.max_age,
        stale_age: rls.route_lookup.stale_age,
        size_limit: rls.route_lookup.cache_size_bytes,
    })
}

/// What pickers and lookup tasks hand the policy, and the waker that runs
/// it to take them.
struct Shared {
    /// Keys calls need looked up.
    needs: RefCell<Vec<KeyMap>>,
    /// Answers of lookups.
    done: RefCell<Vec<(KeyMap, Result<Answer, Status>)>>,
    waker: PolicyWaker,
}

impl Shared {
    fn new(waker: PolicyWaker) -> Self {
        Shared {
            needs: RefCell::default(),
            done: RefCell::default(),
            waker,
        }
    }

    /// A call needs `keys` looked up.
    fn need(&self, keys: KeyMap) {
        self.needs.borrow_mut().push(keys);
        self.waker.wake();
    }

    /// A lookup ended.
    fn answer(&self, keys: KeyMap, result: Result<Answer, Status>) {
        self.done.borrow_mut().push((keys, result));
        self.waker.wake();
    }

    /// Whether the policy has something to take.
    fn pending(&self) -> bool {
        !self.needs.borrow().is_empty() || !self.done.borrow().is_empty()
    }
}

struct RlsLb {
    config: Config,
    cache: Cache,
    children: ChildManager,
    /// Targets whose child config could not be made.
    child_errors: HashMap<String, Status>,
    shared: Rc<Shared>,
    lookups: Option<RouteLookupServiceClient<Channel>>,
    /// The cache generation last published.
    published: Option<u64>,
    /// When the policy last ran.
    last_now: Option<Instant>,
    /// The subscription of each target, with a subscriber.
    subscriptions: HashMap<String, Box<dyn Any>>,
}

fn random() -> f64 {
    (rt::random_u64() >> 11) as f64 / (1u64 << 53) as f64
}

mod lb;

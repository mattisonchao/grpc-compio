//! ring_hash (gRFC A42, with the request hash header of gRFC A76): endpoints
//! are placed on a hash ring in proportion to their weight, and each call
//! goes to the first endpoint at or after its request hash.
//!
//! Endpoints connect lazily: a pick that lands on an idle endpoint asks the
//! driver to connect it ([`PickResult::Connect`]) and waits. When an
//! endpoint fails, the policy keeps one other connection attempt going so
//! that it recovers without calls.

use std::any::Any;
use std::rc::Rc;
use std::time::Instant;

use serde_json::{Map, Value};

use super::BuildContext;
use super::endpoints::Endpoints;
use super::registry::optional;
use super::xxhash::xxh64;
use super::{
    EndpointId, EndpointPicker, LbConfig, LoadBalancer, Output, PickArgs, PickResult, PickRng,
    Picked, PolicyBuilder, Registry, Rng, SubchannelState, Update, config_of, no_endpoints,
    publish_fixed,
};
use crate::Status;
use crate::client::service_config::json::{self, Errors};

pub(super) const NAME: &str = "ring_hash_experimental";

const DEFAULT_MIN_RING_SIZE: u64 = 1024;
/// The largest `minRingSize` and `maxRingSize` a config may set.
const MAX_RING_SIZE: u64 = 8 * 1024 * 1024;
/// The ring never gets more entries than this, whatever the config asks, as
/// gRPC caps it by default: larger rings cost memory without spreading load
/// much better.
pub(super) const RING_SIZE_CAP: u64 = 4096;

pub(super) struct Builder;

impl PolicyBuilder for Builder {
    fn name(&self) -> &'static str {
        NAME
    }

    fn parse_config(
        &self,
        config: &Map<String, Value>,
        path: &str,
        _registry: &Registry,
        errors: &mut Errors,
    ) -> Option<Rc<dyn LbConfig>> {
        let mut ok = true;
        let mut size = |key: &str, default: u64, errors: &mut Errors| {
            let Some(n) = optional(config, key, path, errors, json::unsigned) else {
                return default;
            };
            if !(1..=MAX_RING_SIZE).contains(&n) {
                errors.add(
                    &json::field(path, key),
                    format!("must be between 1 and {MAX_RING_SIZE}"),
                );
                ok = false;
            }
            n
        };
        let min_ring_size = size("minRingSize", DEFAULT_MIN_RING_SIZE, errors);
        let max_ring_size = size("maxRingSize", MAX_RING_SIZE, errors);
        if ok && min_ring_size > max_ring_size {
            errors.add(
                &json::field(path, "minRingSize"),
                "must not be greater than maxRingSize",
            );
            ok = false;
        }
        let mut request_hash_header = None;
        let header_path = json::field(path, "requestHashHeader");
        if let Some(name) = json::get(config, "requestHashHeader")
            .and_then(|v| json::string(v, &header_path, errors))
        {
            let name = name.to_ascii_lowercase();
            let field = json::field(path, "requestHashHeader");
            if name.is_empty() {
                // Empty means unset.
            } else if http::HeaderName::from_bytes(name.as_bytes()).is_err() {
                errors.add(&field, "is not a valid header name");
                ok = false;
            } else if name.ends_with("-bin") {
                errors.add(&field, "must not be a binary header");
                ok = false;
            } else {
                request_hash_header = Some(Rc::from(name));
            }
        }
        ok.then(|| {
            Rc::new(Config {
                min_ring_size: min_ring_size.min(RING_SIZE_CAP),
                max_ring_size: max_ring_size.min(RING_SIZE_CAP),
                request_hash_header,
            }) as Rc<dyn LbConfig>
        })
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    /// After the cap.
    pub(super) min_ring_size: u64,
    /// After the cap.
    pub(super) max_ring_size: u64,
    /// The header whose value is hashed for each call. Without it, the hash
    /// comes from the pick ([`PickArgs::hash`]).
    pub(super) request_hash_header: Option<Rc<str>>,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(RingHash {
            config: self.clone(),
            endpoints: Endpoints::default(),
            ring: Rc::new(Vec::new()),
            rng: Rng::new(ctx.seed()),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// A ring entry: a hash and the index of its endpoint.
type Entry = (u64, usize);

/// Places endpoints, given as (hash key, weight), on a ring as A42 does: the
/// lightest endpoint gets at least `min_size * its share` entries, unless
/// that makes the ring bigger than `max_size`. Entry `n` of an endpoint
/// hashes `"<hash key>_<n>"`.
pub(super) fn build_ring(endpoints: &[(&str, u32)], min_size: u64, max_size: u64) -> Vec<Entry> {
    if endpoints.is_empty() {
        return Vec::new();
    }
    let weights: Vec<f64> = endpoints
        .iter()
        .map(|(_, w)| f64::from((*w).max(1)))
        .collect();
    let total: f64 = weights.iter().sum();
    let min_share = weights.iter().fold(f64::INFINITY, |m, w| m.min(w / total));
    let scale = ((min_share * min_size as f64).ceil() / min_share).min(max_size as f64);
    let mut ring = Vec::with_capacity(scale.ceil() as usize);
    let mut placed = 0.0;
    let mut target = 0.0;
    for (index, ((key, _), weight)) in endpoints.iter().zip(&weights).enumerate() {
        target += scale * weight / total;
        let mut n = 0u64;
        while placed < target {
            let hash = xxh64(format!("{key}_{n}").as_bytes(), 0);
            ring.push((hash, index));
            n += 1;
            placed += 1.0;
        }
    }
    ring.sort_by_key(|&(hash, _)| hash);
    ring
}

struct RingHash {
    config: Config,
    endpoints: Endpoints,
    ring: Rc<Vec<Entry>>,
    rng: Rng,
}

impl RingHash {
    /// The state of the endpoints together (A42): ready if one is, failing
    /// if two are, else connecting if one is or if one of several failed,
    /// else idle if one is, else failing.
    fn aggregate(&self) -> SubchannelState {
        let (mut connecting, mut idle) = (0, 0);
        let mut failures = Vec::new();
        for t in &self.endpoints.list {
            match t.state() {
                SubchannelState::Ready => return SubchannelState::Ready,
                SubchannelState::Connecting => connecting += 1,
                SubchannelState::Idle => idle += 1,
                SubchannelState::TransientFailure(status) => failures.push(status),
            }
        }
        if failures.len() >= 2 {
            SubchannelState::TransientFailure(failures.swap_remove(0))
        } else if connecting > 0 || (failures.len() == 1 && self.endpoints.len() > 1) {
            SubchannelState::Connecting
        } else if idle > 0 {
            SubchannelState::Idle
        } else {
            SubchannelState::TransientFailure(failures.pop().unwrap_or_else(no_endpoints))
        }
    }

    /// While an endpoint is failing and none is connecting, connects the
    /// first idle endpoint after `after`, so the policy recovers without
    /// waiting for calls.
    fn keep_one_connecting(&mut self, after: usize, out: &mut Output) {
        let list = &mut self.endpoints.list;
        if !list.iter().any(|t| t.failure.is_some()) {
            return;
        }
        if list
            .iter()
            .any(|t| matches!(t.raw, SubchannelState::Connecting))
        {
            return;
        }
        let n = list.len();
        if let Some(i) = (1..=n)
            .map(|k| (after + k) % n)
            .find(|&i| matches!(list[i].raw, SubchannelState::Idle) && list[i].failure.is_none())
        {
            out.connect(list[i].endpoint.id);
            list[i].raw = SubchannelState::Connecting;
        }
    }

    fn publish(&mut self, out: &mut Output) {
        let state = self.aggregate();
        let endpoints = self
            .endpoints
            .list
            .iter()
            .map(|t| (t.endpoint.id, t.state()))
            .collect();
        out.publish(
            state,
            Rc::new(RingPicker {
                ring: self.ring.clone(),
                endpoints,
                header: self.config.request_hash_header.clone(),
                rng: PickRng::new(self.rng.next_u64()),
            }),
        );
    }
}

impl LoadBalancer for RingHash {
    fn update(&mut self, update: Update, _now: Instant, out: &mut Output) -> Result<(), Status> {
        self.config = config_of(&*update.config, NAME)?;
        match update.endpoints {
            Ok(list) => {
                self.endpoints.set(list);
            }
            Err(status) => {
                if self.endpoints.is_empty() {
                    publish_fixed(SubchannelState::TransientFailure(status.clone()), out);
                    return Err(status);
                }
            }
        }
        if self.endpoints.is_empty() {
            self.ring = Rc::new(Vec::new());
            publish_fixed(SubchannelState::TransientFailure(no_endpoints()), out);
            out.request_resolution();
            return Err(no_endpoints());
        }
        let keys: Vec<(&str, u32)> = self
            .endpoints
            .list
            .iter()
            .map(|t| (&*t.endpoint.hash_key, t.endpoint.weight))
            .collect();
        self.ring = Rc::new(build_ring(
            &keys,
            self.config.min_ring_size,
            self.config.max_ring_size,
        ));
        self.keep_one_connecting(0, out);
        self.publish(out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        _now: Instant,
        out: &mut Output,
    ) {
        let Some(change) = self.endpoints.report(id, state) else {
            return;
        };
        if change.backoff_over {
            // A failed endpoint tries again as soon as it may, as gRPC's
            // pick_first does.
            out.connect(id);
            self.endpoints.list[change.index].raw = SubchannelState::Connecting;
        }
        if change.failed {
            out.request_resolution();
            self.keep_one_connecting(change.index, out);
        }
        self.publish(out);
    }

    fn exit_idle(&mut self, _now: Instant, out: &mut Output) {
        let list = &mut self.endpoints.list;
        if list
            .iter()
            .any(|t| matches!(t.raw, SubchannelState::Connecting))
        {
            return;
        }
        let Some(t) = list
            .iter_mut()
            .find(|t| matches!(t.raw, SubchannelState::Idle))
        else {
            return;
        };
        out.connect(t.endpoint.id);
        t.raw = SubchannelState::Connecting;
        self.publish(out);
    }
}

struct RingPicker {
    ring: Rc<Vec<Entry>>,
    /// Each endpoint's id and state, by the index ring entries use.
    endpoints: Vec<(EndpointId, SubchannelState)>,
    header: Option<Rc<str>>,
    rng: PickRng,
}

impl RingPicker {
    /// The request hash, and whether it is random (no hash for the call).
    fn hash(&self, call: &PickArgs<'_>) -> (u64, bool) {
        let hash = match &self.header {
            Some(name) => {
                let mut values = call.metadata.get_all(&**name).iter().peekable();
                if values.peek().is_none() {
                    None
                } else {
                    let joined: Vec<&str> = values.filter_map(|v| v.to_str().ok()).collect();
                    Some(xxh64(joined.join(",").as_bytes(), 0))
                }
            }
            None => call.hash(),
        };
        match hash {
            Some(hash) => (hash, false),
            None => (self.rng.next_u64(), true),
        }
    }

    fn ready(&self, index: usize) -> PickResult {
        PickResult::Ready(Picked::new(self.endpoints[index].0))
    }
}

impl EndpointPicker for RingPicker {
    fn pick(&self, call: &PickArgs<'_>) -> PickResult {
        let n = self.ring.len();
        let (hash, random) = self.hash(call);
        let start = self.ring.partition_point(|&(h, _)| h < hash) % n;
        // Ring positions from the call's hash on, once around.
        let walk = (0..n).map(|k| self.ring[(start + k) % n].1);
        if random {
            // No hash for the call: any ready endpoint will do, and at most
            // one connection attempt is made for it (A76).
            let mut first_idle = None;
            let mut connecting = false;
            for i in walk {
                match &self.endpoints[i].1 {
                    SubchannelState::Ready => return self.ready(i),
                    SubchannelState::Connecting => connecting = true,
                    SubchannelState::Idle => {
                        first_idle.get_or_insert(i);
                    }
                    SubchannelState::TransientFailure(_) => {}
                }
            }
            return match first_idle {
                _ if connecting => PickResult::Queue,
                Some(i) => PickResult::Connect(self.endpoints[i].0),
                None => self.fail(self.ring[start].1),
            };
        }
        // The first endpoint, and the next distinct one, decide unless both
        // are failing; then the first ready endpoint further on does.
        let first = self.ring[start].1;
        let mut tried = 0;
        let mut last = None;
        for i in walk {
            if last == Some(i) {
                continue;
            }
            last = Some(i);
            if tried < 2 {
                tried += 1;
                match &self.endpoints[i].1 {
                    SubchannelState::Ready => return self.ready(i),
                    SubchannelState::Idle => return PickResult::Connect(self.endpoints[i].0),
                    SubchannelState::Connecting => return PickResult::Queue,
                    SubchannelState::TransientFailure(_) => {}
                }
            } else if self.endpoints[i].1.is_ready() {
                return self.ready(i);
            }
        }
        self.fail(first)
    }
}

impl RingPicker {
    fn fail(&self, index: usize) -> PickResult {
        match &self.endpoints[index].1 {
            SubchannelState::TransientFailure(status) => PickResult::Fail(status.clone()),
            _ => PickResult::Fail(Status::unavailable("no ready endpoint on the ring")),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::super::testing::{
        Harness, S, config, config_errors, endpoint, endpoints, failure, kind,
    };
    use super::*;
    use crate::metadata::MetadataMap;

    const RH: &str = r#"[{"ring_hash_experimental": {}}]"#;

    fn sizes(json: &str) -> (u64, u64) {
        let c = config(json);
        let c = c.as_any().downcast_ref::<Config>().unwrap();
        (c.min_ring_size, c.max_ring_size)
    }

    #[test]
    fn config_defaults_bounds_and_cap() {
        assert_eq!(sizes(RH), (1024, RING_SIZE_CAP));
        assert_eq!(
            sizes(r#"[{"ring_hash_experimental": {"minRingSize": 10, "maxRingSize": 100}}]"#),
            (10, 100)
        );
        assert_eq!(
            sizes(r#"[{"ring_hash_experimental": {"minRingSize": 8000, "maxRingSize": 9000}}]"#),
            (RING_SIZE_CAP, RING_SIZE_CAP)
        );
        let e = config_errors(r#"[{"ring_hash_experimental": {"minRingSize": 0}}]"#);
        assert_eq!(
            e[0].0,
            "loadBalancingConfig[0].ring_hash_experimental.minRingSize"
        );
        let e = config_errors(r#"[{"ring_hash_experimental": {"maxRingSize": 8388609}}]"#);
        assert_eq!(
            e[0].0,
            "loadBalancingConfig[0].ring_hash_experimental.maxRingSize"
        );
        let e = config_errors(
            r#"[{"ring_hash_experimental": {"minRingSize": 20, "maxRingSize": 10}}]"#,
        );
        assert_eq!(e[0].1, "must not be greater than maxRingSize");
        let e =
            config_errors(r#"[{"ring_hash_experimental": {"requestHashHeader": "x-key-bin"}}]"#);
        assert_eq!(e[0].1, "must not be a binary header");
        let e =
            config_errors(r#"[{"ring_hash_experimental": {"requestHashHeader": "bad header"}}]"#);
        assert_eq!(e[0].1, "is not a valid header name");
    }

    fn per_endpoint(ring: &[Entry]) -> BTreeMap<usize, usize> {
        let mut m = BTreeMap::new();
        for &(_, i) in ring {
            *m.entry(i).or_default() += 1;
        }
        m
    }

    #[test]
    fn ring_size_follows_min_and_max() {
        let eps = [("a:1", 1), ("b:1", 1), ("c:1", 1)];
        // The lightest share (1/3) times 1024, rounded up, scaled back.
        let ring = build_ring(&eps, 1024, 4096);
        assert_eq!(ring.len(), 1026);
        assert!(ring.windows(2).all(|w| w[0].0 <= w[1].0));
        let counts = per_endpoint(&ring);
        assert_eq!(
            counts.values().copied().collect::<Vec<_>>(),
            [342, 342, 342]
        );
        // Capped by the max.
        assert_eq!(build_ring(&eps, 1024, 100).len(), 100);
        // Entries are the hashes of "<key>_<n>".
        assert!(ring.iter().any(|&(h, i)| i == 0 && h == xxh64(b"a:1_0", 0)));
        assert!(
            ring.iter()
                .any(|&(h, i)| i == 2 && h == xxh64(b"c:1_341", 0))
        );
    }

    #[test]
    fn ring_entries_follow_weights() {
        let ring = build_ring(&[("a:1", 1), ("b:1", 3)], 100, 4096);
        // A quarter of a ring of 100 (the min) and three quarters.
        let counts = per_endpoint(&ring);
        assert_eq!((counts[&0], counts[&1]), (25, 75));
        // The lightest gets at least its share of the min, rounded up: 2 of
        // 1024 / 1001, so the ring has 2002 entries.
        let ring = build_ring(&[("a:1", 1), ("b:1", 1000)], 1024, 4096);
        assert_eq!(ring.len(), 2002);
        assert_eq!(per_endpoint(&ring)[&0], 2);
        // Unless that passes the max.
        let ring = build_ring(&[("a:1", 1), ("b:1", 1000)], 4096, 1000);
        assert_eq!(ring.len(), 1000);
        assert_eq!(per_endpoint(&ring)[&0], 1);
    }

    fn hash_landing_on(h: &Harness, target: EndpointId) -> u64 {
        let md = MetadataMap::new();
        (0..u64::MAX)
            .map(|k| k.wrapping_mul(0x9e37_79b9_7f4a_7c15))
            .find(|&hash| matches!(h.pick_with(Some(hash), &md), PickResult::Ready(p) if p.endpoint == target))
            .unwrap()
    }

    fn pick_hash(h: &Harness, hash: u64) -> String {
        kind(&h.pick_with(Some(hash), &MetadataMap::new()))
    }

    #[test]
    fn same_hash_same_endpoint() {
        let mut h = Harness::new(RH);
        h.update(endpoints(1..=4)).unwrap();
        assert!(h.connects().is_empty(), "connects lazily");
        assert_eq!(h.state(), S::Idle);
        h.ready(1..=4);
        let mut seen = BTreeMap::new();
        for k in 0..2000u64 {
            let hash = k.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            let a = pick_hash(&h, hash);
            assert_eq!(a, pick_hash(&h, hash));
            *seen.entry(a).or_insert(0) += 1;
        }
        // Spread roughly evenly.
        assert_eq!(seen.len(), 4);
        assert!(seen.values().all(|&n| (350..650).contains(&n)), "{seen:?}");
    }

    #[test]
    fn removing_an_endpoint_moves_few_other_calls() {
        let mut h = Harness::new(RH);
        h.update(endpoints(1..=4)).unwrap();
        h.ready(1..=4);
        let hashes: Vec<u64> = (0..500u64)
            .map(|k| k.wrapping_mul(0x9e37_79b9_7f4a_7c15))
            .collect();
        let before: Vec<String> = hashes.iter().map(|&x| pick_hash(&h, x)).collect();
        h.update(endpoints(1..=3)).unwrap();
        // The ring is rebuilt with more entries per endpoint, so a few calls
        // of the others move too, but most stay.
        let kept: Vec<(&String, String)> = hashes
            .iter()
            .zip(&before)
            .filter(|(_, b)| *b != "ready 4")
            .map(|(&x, b)| (b, pick_hash(&h, x)))
            .collect();
        let stayed = kept.iter().filter(|(b, a)| *b == a).count();
        assert!(
            stayed * 100 >= kept.len() * 75,
            "{stayed} of {}",
            kept.len()
        );
    }

    #[test]
    fn idle_endpoint_is_connected_by_the_pick() {
        let mut h = Harness::new(RH);
        h.update(endpoints([1, 2])).unwrap();
        h.ready([2]);
        let hash = hash_landing_on(&h, 2);
        // Find a hash landing on endpoint 1 by making 1 ready on a copy.
        let mut other = Harness::new(RH);
        other.update(endpoints([1, 2])).unwrap();
        other.ready([1]);
        let to_one = hash_landing_on(&other, 1);
        assert_eq!(pick_hash(&h, to_one), "connect 1");
        assert_eq!(pick_hash(&h, hash), "ready 2");
        h.set(1, SubchannelState::Connecting);
        assert_eq!(pick_hash(&h, to_one), "queue");
        h.set(1, SubchannelState::Ready);
        assert_eq!(pick_hash(&h, to_one), "ready 1");
    }

    #[test]
    fn failed_first_endpoint_falls_over_to_the_next() {
        let mut h = Harness::new(RH);
        h.update(endpoints([1, 2, 3])).unwrap();
        h.ready([1]);
        let to_one = hash_landing_on(&h, 1);
        h.set(1, failure("one down"));
        assert_eq!(h.resolutions(), 1);
        // The pick moves on to the next endpoint on the ring, which is idle.
        // (The policy itself is connecting one of them already.)
        let r = pick_hash(&h, to_one);
        assert!(
            ["connect 2", "connect 3", "queue"].contains(&r.as_str()),
            "{r}"
        );
        // When the next is failing too, any ready endpoint further on.
        h.ready([2, 3]);
        let r = pick_hash(&h, to_one);
        assert!(r == "ready 2" || r == "ready 3", "{r}");
        h.set(2, failure("two down"));
        h.set(3, failure("three down"));
        assert_eq!(pick_hash(&h, to_one), "fail one down");
        assert!(matches!(h.state(), S::Failure(_)));
    }

    #[test]
    fn aggregate_state_follows_a42() {
        let mut h = Harness::new(RH);
        h.update(endpoints([1, 2, 3])).unwrap();
        assert_eq!(h.state(), S::Idle);
        // One failure of several reads as connecting, and the policy starts
        // another attempt itself.
        h.set(1, failure("x"));
        assert_eq!(h.state(), S::Connecting);
        assert_eq!(h.connects(), [2]);
        h.set(2, SubchannelState::Connecting);
        assert_eq!(h.state(), S::Connecting);
        h.set(2, failure("y"));
        assert_eq!(h.state(), S::Failure("x".into()));
        assert_eq!(h.connects(), [3]);
        h.set(3, SubchannelState::Ready);
        assert_eq!(h.state(), S::Ready);
        // A single endpoint that fails is a failure.
        let mut one = Harness::new(RH);
        one.update(endpoints([1])).unwrap();
        one.set(1, failure("z"));
        assert_eq!(one.state(), S::Failure("z".into()));
    }

    #[test]
    fn failed_endpoint_reconnects_after_backoff() {
        let mut h = Harness::new(RH);
        h.update(endpoints([1, 2])).unwrap();
        h.set(1, failure("x"));
        h.connects();
        h.set(1, SubchannelState::Idle);
        assert_eq!(h.connects(), [1]);
        // Still failing until ready.
        h.set(1, SubchannelState::Connecting);
        h.set(2, failure("y"));
        assert!(matches!(h.state(), S::Failure(_)));
        h.set(1, SubchannelState::Ready);
        assert_eq!(h.state(), S::Ready);
    }

    #[test]
    fn exit_idle_connects_one_endpoint() {
        let mut h = Harness::new(RH);
        h.update(endpoints([1, 2])).unwrap();
        h.exit_idle();
        assert_eq!(h.connects(), [1]);
        h.set(1, SubchannelState::Connecting);
        h.exit_idle();
        assert!(h.connects().is_empty());
    }

    #[test]
    fn header_hash_and_random_hash() {
        let mut h = Harness::new(r#"[{"ring_hash_experimental": {"requestHashHeader": "X-Key"}}]"#);
        h.update(endpoints(1..=3)).unwrap();
        h.ready(1..=3);
        let mut md = MetadataMap::new();
        md.insert("x-key", "user-7".parse().unwrap());
        let first = kind(&h.pick_with(None, &md));
        for _ in 0..20 {
            assert_eq!(kind(&h.pick_with(None, &md)), first);
        }
        // The pick's own hash is not used when a header is configured.
        assert_eq!(kind(&h.pick_with(Some(1), &md)), first);
        // Without the header, picks spread at random over ready endpoints.
        let empty = MetadataMap::new();
        let spread: std::collections::BTreeSet<String> =
            (0..50).map(|_| kind(&h.pick_with(None, &empty))).collect();
        assert_eq!(spread.len(), 3);
    }

    #[test]
    fn random_hash_prefers_ready_and_connects_at_most_one() {
        let mut h = Harness::new(RH);
        h.update(endpoints(1..=3)).unwrap();
        let empty = MetadataMap::new();
        assert!(kind(&h.pick_with(None, &empty)).starts_with("connect "));
        h.set(2, SubchannelState::Connecting);
        assert_eq!(kind(&h.pick_with(None, &empty)), "queue");
        h.set(3, SubchannelState::Ready);
        for _ in 0..20 {
            assert_eq!(kind(&h.pick_with(None, &empty)), "ready 3");
        }
    }

    #[test]
    fn no_endpoints_fails() {
        let mut h = Harness::new(RH);
        assert!(h.update(vec![]).is_err());
        assert!(matches!(h.state(), S::Failure(_)));
        assert_eq!(h.resolutions(), 1);
        h.update(vec![endpoint(1)]).unwrap();
        assert_eq!(h.state(), S::Idle);
    }
}

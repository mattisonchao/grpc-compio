//! Typed attributes: what a resolver says about an endpoint beyond its
//! addresses, and the per-call values pickers read.

use std::any::{Any, TypeId};
use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;

/// Values keyed by their type, at most one per type. Cheap to clone (an
/// `Rc`); adding a value makes a new map.
///
/// ```
/// use grpc_compio::client::lb::{Attributes, Locality};
///
/// let attributes = Attributes::new().with(Locality::new("us-east1-b", 3));
/// assert_eq!(attributes.get::<Locality>().unwrap().weight, 3);
/// assert!(attributes.get::<u32>().is_none());
/// ```
#[derive(Clone, Default)]
pub struct Attributes(Rc<Vec<(TypeId, Rc<dyn Any>)>>);

impl Attributes {
    /// No attributes.
    pub fn new() -> Self {
        Self::default()
    }

    /// These attributes and `value`, which replaces one of the same type.
    pub fn with<T: 'static>(self, value: T) -> Self {
        let key = TypeId::of::<T>();
        let mut values: Vec<_> = self.0.iter().filter(|(k, _)| *k != key).cloned().collect();
        values.push((key, Rc::new(value)));
        Attributes(Rc::new(values))
    }

    /// The value of type `T`, if there is one.
    pub fn get<T: 'static>(&self) -> Option<&T> {
        let key = TypeId::of::<T>();
        self.0
            .iter()
            .find(|(k, _)| *k == key)
            .and_then(|(_, v)| v.downcast_ref())
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for Attributes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Attributes")
            .field("len", &self.0.len())
            .finish()
    }
}

/// An endpoint attribute: the locality an endpoint is in and the
/// locality's weight, which `wrr_locality` spreads calls by.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Locality {
    /// A name unique among the endpoints' localities.
    pub name: Rc<str>,
    /// The locality's weight; 0 means it takes no calls.
    pub weight: u32,
}

impl Locality {
    /// Locality `name` of `weight`.
    pub fn new(name: impl Into<Rc<str>>, weight: u32) -> Self {
        Locality {
            name: name.into(),
            weight,
        }
    }
}

/// An endpoint attribute: the endpoint's host name as the resolver knows
/// it, such as xDS's `Endpoint.hostname`, or a LOGICAL_DNS cluster's name
/// and port. A policy may send calls to the endpoint with it as their
/// `:authority` (xDS authority rewriting, gRFC A81).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hostname(pub Rc<str>);

/// A resolver attribute, in [`Update::attributes`](super::Update::attributes):
/// the grpclb balancers named by the target's `_grpclb._tcp.<host>` SRV
/// records (gRFC A5), for the `grpclb` policy. They never appear in the
/// endpoint list (gRFC A26).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct GrpclbBalancers {
    /// The balancers, in the order DNS gave them.
    pub balancers: Vec<GrpclbBalancer>,
}

impl GrpclbBalancers {
    /// These balancers, in this order.
    pub fn new(balancers: impl IntoIterator<Item = GrpclbBalancer>) -> Self {
        GrpclbBalancers {
            balancers: balancers.into_iter().collect(),
        }
    }
}

/// One grpclb balancer: an address of an SRV record's target.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct GrpclbBalancer {
    /// The address to connect to.
    pub address: SocketAddr,
    /// The SRV record's target host name, which the balancer channel uses as
    /// its authority.
    pub name: Rc<str>,
}

impl GrpclbBalancer {
    /// The balancer at `address`, named `name`.
    pub fn new(address: SocketAddr, name: impl Into<Rc<str>>) -> Self {
        GrpclbBalancer {
            address,
            name: name.into(),
        }
    }
}

/// A resolver attribute the channel adds to [`Update::attributes`](super::Update::attributes):
/// the endpoints the policy asked for with
/// [`Output::own_endpoints`](super::Output::own_endpoints), in the order it
/// asked, with the ids the channel gave them. An endpoint that is also the
/// resolver's has the same id in both lists.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct OwnEndpoints {
    /// The endpoints, in the order the policy asked for them.
    pub endpoints: Vec<super::EndpointState>,
}

/// The `grpc.lb.locality` label of gRFC A78 for a locality named `name`:
/// `{region=..., zone=..., sub_zone=...}` for the JSON names the xDS
/// resolver gives localities (`{"region": .., "zone": .., "subZone": ..}`),
/// and `name` itself for any other name.
///
/// ```
/// use grpc_compio::client::lb::locality_label;
///
/// let name = r#"{"region":"us-east1","zone":"us-east1-b","subZone":""}"#;
/// assert_eq!(locality_label(name), "{region=us-east1, zone=us-east1-b, sub_zone=}");
/// assert_eq!(locality_label("east"), "east");
/// ```
pub fn locality_label(name: &str) -> String {
    let Ok(serde_json::Value::Object(fields)) = serde_json::from_str(name) else {
        return name.to_owned();
    };
    let field = |key: &str| fields.get(key).and_then(serde_json::Value::as_str);
    match (field("region"), field("zone"), field("subZone")) {
        (Some(region), Some(zone), Some(sub_zone)) => {
            format!("{{region={region}, zone={zone}, sub_zone={sub_zone}}}")
        }
        _ => name.to_owned(),
    }
}

/// A per-call attribute, in the request's extensions: the hash ring_hash
/// places the call by, as the xDS config selector computes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestHash(pub u64);

/// A per-call attribute, in the request's extensions: the host a stateful
/// session wants the call to go to (gRFC A55), as `ip:port`, or as the
/// comma-separated addresses of an endpoint that has several (gRFC A61).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OverrideHost(pub String);

impl OverrideHost {
    /// The host as an address, if it is a single one.
    pub fn address(&self) -> Option<SocketAddr> {
        self.0.parse().ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_value_per_type() {
        let a = Attributes::new().with(5u32).with("x");
        let b = a.clone().with(7u32);
        assert_eq!(a.get::<u32>(), Some(&5));
        assert_eq!(b.get::<u32>(), Some(&7));
        assert_eq!(b.get::<&str>(), Some(&"x"));
        assert!(Attributes::new().is_empty());
        assert_eq!(format!("{b:?}"), "Attributes { len: 2 }");
    }

    #[test]
    fn grpclb_balancers_keep_their_order() {
        let a = GrpclbBalancer::new("10.0.0.1:1234".parse().unwrap(), "lb1.example");
        let b = GrpclbBalancer::new("10.0.0.2:1234".parse().unwrap(), "lb2.example");
        let balancers = GrpclbBalancers::new([a.clone(), b.clone()]);
        assert_eq!(balancers.balancers, vec![a, b]);
        assert_eq!(&*balancers.balancers[1].name, "lb2.example");
    }

    #[test]
    fn override_host_parses_its_address() {
        let host = OverrideHost("10.0.0.1:443".into());
        assert_eq!(host.address(), Some("10.0.0.1:443".parse().unwrap()));
        assert_eq!(OverrideHost("nope".into()).address(), None);
    }
}

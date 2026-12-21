//! [`ControlPlane`]: an xDS management server whose resources a simulated
//! test changes mid-run.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;

use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::rt::sim::{Cluster, ClusterError, Node};
use grpc_compio::server::Server;
use serde_json::{Value, json};

use crate::bootstrap::Bootstrap;
use crate::client::XdsClient;
use crate::control_plane::{AdsServer, Scenario, Store};
use crate::lb::{self, LoadStore};
use crate::resolver::{TargetError, XdsResolver};

/// The port the control plane serves ADS on.
const PORT: u16 = 18000;

/// A locality of a cluster's endpoints (an EDS `LocalityLbEndpoints`): its
/// zone, weight, priority and endpoints.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct Locality {
    zone: String,
    weight: u32,
    priority: u32,
    endpoints: Vec<SocketAddr>,
}

impl Locality {
    /// The locality of `zone`, with weight 1, priority 0 and no endpoints.
    pub fn new(zone: impl Into<String>) -> Self {
        Self {
            zone: zone.into(),
            weight: 1,
            priority: 0,
            endpoints: Vec::new(),
        }
    }

    /// Its load-balancing weight among the localities of its priority.
    pub fn weight(mut self, weight: u32) -> Self {
        self.weight = weight;
        self
    }

    /// Its priority: 0 is used first, higher ones when the lower fail.
    pub fn priority(mut self, priority: u32) -> Self {
        self.priority = priority;
        self
    }

    /// Adds an endpoint: a cluster `Node` or an address.
    pub fn endpoint(mut self, endpoint: impl Into<SocketAddr>) -> Self {
        self.endpoints.push(endpoint.into());
        self
    }

    fn to_json(&self) -> Value {
        let addresses: Vec<String> = self.endpoints.iter().map(ToString::to_string).collect();
        json!({"zone": self.zone, "weight": self.weight, "priority": self.priority,
               "addresses": addresses})
    }
}

/// What the control plane serves.
#[derive(Default)]
struct Model {
    /// Client listeners (services) and the cluster each routes to.
    services: BTreeMap<String, String>,
    /// Clusters: their load-balancing policy and localities.
    clusters: BTreeMap<String, (String, Vec<Locality>)>,
}

impl Model {
    fn scenario(&self) -> Scenario {
        let mut listeners = Vec::new();
        let mut route_configs = Vec::new();
        for (service, cluster) in &self.services {
            let routes = format!("{service}-routes");
            listeners.push(json!({"name": service, "route_config": routes}));
            route_configs.push(json!({"name": routes, "virtual_hosts": [
                {"domains": ["*"], "routes": [{"prefix": "/", "cluster": cluster}]}]}));
        }
        let mut clusters = Vec::new();
        let mut endpoints = Vec::new();
        for (name, (policy, localities)) in &self.clusters {
            clusters.push(json!({"name": name, "lb_policy": policy}));
            let localities: Vec<Value> = localities.iter().map(Locality::to_json).collect();
            endpoints.push(json!({"name": name, "localities": localities}));
        }
        let scenario = json!({"listeners": listeners, "route_configs": route_configs,
                              "clusters": clusters, "endpoints": endpoints});
        Scenario::from_json(&scenario.to_string())
            .expect("the control plane's own scenarios are well formed")
    }
}

/// An xDS management server on a simulated node, serving ADS (state of the
/// world) from a store the test changes mid-run: services, clusters, their
/// localities with weights and priorities, and their endpoints. Every
/// change reaches every client at once.
pub struct ControlPlane {
    cluster: Cluster,
    store: Rc<Store>,
    model: RefCell<Model>,
}

impl fmt::Debug for ControlPlane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let model = self.model.borrow();
        f.debug_struct("ControlPlane")
            .field("node", &self.node().name())
            .field("services", &model.services)
            .field("clusters", &model.clusters.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl ControlPlane {
    /// Starts a control plane serving nothing yet, on a node of its own
    /// named `<name>-0`.
    pub async fn start(name: &str) -> Result<Self, ClusterError> {
        let store = Store::from_scenario(&Scenario::default());
        let cluster = Cluster::builder()
            .nodes(1)
            .name(name)
            .port(PORT)
            .start({
                let store = store.clone();
                move |_| {
                    let store = store.clone();
                    async move { Server::builder().add_service(AdsServer::new(store)) }
                }
            })
            .await?;
        Ok(Self {
            cluster,
            store,
            model: RefCell::default(),
        })
    }

    /// The control plane's node: crash it, partition it, restart it.
    pub fn node(&self) -> &Node {
        &self.cluster[0]
    }

    fn change(&self, f: impl FnOnce(&mut Model)) {
        let mut model = self.model.borrow_mut();
        f(&mut model);
        self.store.replace(&model.scenario());
    }

    /// Serves `service` (the client target `xds:///<service>`), routing
    /// every call to `cluster`.
    pub fn service(&self, service: &str, cluster: &str) {
        self.change(|model| {
            model
                .services
                .insert(service.to_owned(), cluster.to_owned());
            model
                .clusters
                .entry(cluster.to_owned())
                .or_insert_with(|| ("round_robin".to_owned(), Vec::new()));
        });
    }

    /// Sets the load-balancing policy of `cluster`: `round_robin` (the
    /// default), `ring_hash` or `least_request`.
    pub fn lb_policy(&self, cluster: &str, policy: &str) {
        self.change(|model| {
            let entry = model
                .clusters
                .entry(cluster.to_owned())
                .or_insert_with(|| (String::new(), Vec::new()));
            entry.0 = policy.to_owned();
        });
    }

    /// Replaces the localities of `cluster`.
    pub fn set_endpoints(&self, cluster: &str, localities: impl IntoIterator<Item = Locality>) {
        let localities: Vec<_> = localities.into_iter().collect();
        self.change(|model| {
            let entry = model
                .clusters
                .entry(cluster.to_owned())
                .or_insert_with(|| ("round_robin".to_owned(), Vec::new()));
            entry.1 = localities;
        });
    }

    /// Edits the locality `zone` of `cluster`; `false` if there is none.
    fn edit_locality(&self, cluster: &str, zone: &str, f: impl FnOnce(&mut Locality)) -> bool {
        let mut found = false;
        self.change(|model| {
            let locality = model
                .clusters
                .get_mut(cluster)
                .and_then(|(_, localities)| localities.iter_mut().find(|l| l.zone == zone));
            if let Some(locality) = locality {
                f(locality);
                found = true;
            }
        });
        found
    }

    /// Gives the locality `zone` of `cluster` a new weight.
    pub fn reweight(&self, cluster: &str, zone: &str, weight: u32) -> bool {
        self.edit_locality(cluster, zone, |l| l.weight = weight)
    }

    /// Takes every endpoint out of the locality `zone` of `cluster`, as a
    /// zone drained for maintenance: its calls go to the other localities,
    /// or to the next priority.
    pub fn drain_locality(&self, cluster: &str, zone: &str) -> bool {
        self.edit_locality(cluster, zone, |l| l.endpoints.clear())
    }

    /// Removes an endpoint from every locality of `cluster`; `false` if it
    /// had none.
    pub fn remove_endpoint(&self, cluster: &str, endpoint: impl Into<SocketAddr>) -> bool {
        let addr = endpoint.into();
        let mut removed = false;
        self.change(|model| {
            for locality in model
                .clusters
                .get_mut(cluster)
                .into_iter()
                .flat_map(|c| &mut c.1)
            {
                let before = locality.endpoints.len();
                locality.endpoints.retain(|e| *e != addr);
                removed |= locality.endpoints.len() != before;
            }
        });
        removed
    }

    /// A bootstrap (JSON) that points xDS clients at this control plane.
    pub fn bootstrap(&self) -> String {
        json!({
            "xds_servers": [{"server_uri": format!("{}:{PORT}", self.node().name()),
                             "channel_creds": [{"type": "insecure"}]}],
            "node": {"id": "sim-client"}
        })
        .to_string()
    }

    /// An xDS client of this control plane.
    pub fn client(&self) -> XdsClient {
        let bootstrap = Bootstrap::from_json(&self.bootstrap())
            .expect("the control plane's own bootstrap is well formed");
        XdsClient::new(bootstrap)
    }

    /// A channel to `xds:///<service>`, through a client of its own, with
    /// the xDS load-balancing policies.
    pub fn channel(&self, service: &str) -> Result<Channel, TargetError> {
        let client = self.client();
        let resolver = XdsResolver::new(&client, &format!("xds:///{service}"))?;
        let template = Endpoint::try_from(format!("http://{service}"))
            .expect("a service name makes an endpoint");
        Ok(Channel::balanced(template, resolver)
            .registry(lb::registry(Rc::new(LoadStore::default())))
            .build())
    }
}

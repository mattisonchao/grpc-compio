//! Cloud Service Mesh (CSM) observability: metrics labelled with the
//! workloads at both ends of each call. See [`CsmPlugin`].

mod labels;
mod layers;
mod peer;
mod plugin;

pub(crate) use self::labels::{CsmCall, CsmLabels};
pub use self::layers::{CsmClientLayer, CsmServerLayer};
pub use self::plugin::{CsmPlugin, CsmPluginBuilder};

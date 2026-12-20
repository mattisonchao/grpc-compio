//! What the `cds` policy builds for one cluster: a priority list over the
//! priorities of its leaf clusters (in aggregate order), each priority with
//! its cluster's settings (drops, circuit breaking, load reporting, TLS,
//! endpoint policy) and its localities, and the endpoint list with the
//! hierarchical paths that route each endpoint to its priority and
//! locality (gRFCs A27, A28, A37, A56).
//!
//! Priority child names stay the same across updates while their
//! localities do (`<cluster>[child<n>]`), so a child policy is reused
//! rather than rebuilt when priorities shift.

pub use self::lb_policy::lb_policy_json;
use self::lb_policy::outlier_json;
pub use self::priority_namer::PriorityNamer;
use self::tree::TreeEndpointSrc;
pub use self::tree::{ClusterTree, PriorityChild, TreeEndpoint, locality_name};

mod lb_policy;
mod priority_namer;
#[cfg(test)]
mod tests;
mod tree;

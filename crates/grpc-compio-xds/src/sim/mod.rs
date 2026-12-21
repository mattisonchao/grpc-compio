//! xDS for simulated tests (`--cfg compio_sim`): a [`ControlPlane`] on a
//! simulated node whose clusters, localities and endpoints the test changes
//! mid-run, and channels that follow it, for load-balancing and failover
//! tests. It serves the crate's own [`control_plane`](crate::control_plane)
//! store over ADS.
//!
//! Hidden, and only with the `control-plane` feature: it is for tests.

mod control_plane;

pub use self::control_plane::{ControlPlane, Locality};

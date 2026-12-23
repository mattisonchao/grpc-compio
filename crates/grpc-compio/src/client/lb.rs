//! Load balancing: how a balanced channel spreads calls across the
//! endpoints its resolver finds.
//!
//! Pick a [`Policy`]: `round_robin`, `pick_first`, any policy a service
//! config names, or a [`Picker`] of your own over the ready [`Backend`]s.
//! A [`SubchannelState`] is how an endpoint's connection is doing, and a
//! [`LoadReport`] is what an endpoint's ORCA report says.

pub use super::balance::policies::{LoadReport, SubchannelState};
pub use super::balance::{Backend, ConfiguredPolicy, PickInfo, Picker, Policy};
// Inside the crate, the policy API is reached here too; outside it, through
// `client::__internal`.
#[allow(unused_imports)]
pub(crate) use super::balance::policies::*;

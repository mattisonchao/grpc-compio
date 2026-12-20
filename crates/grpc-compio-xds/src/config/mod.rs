//! A channel's complete xDS configuration, kept up to date.
//!
//! A [`ConfigWatcher`] watches a listener and everything it leads to: its
//! route configuration, the clusters of the virtual host for the channel's
//! authority (through aggregate clusters) and their endpoints. It yields a
//! new [`XdsConfig`] only when every one of those resources has an answer,
//! so a configuration never mixes old and new versions halfway through a
//! change (gRFC A74).

pub(crate) mod dependencies;

use self::dynamic::DynamicShared;
pub use self::dynamic::{ClusterSubscription, DynamicClusters};
pub use self::watcher::{ConfigError, ConfigWatcher};
pub use dependencies::{ClusterChildren, ClusterConfig, XdsConfig};

mod dynamic;
#[cfg(test)]
mod tests;
mod watcher;

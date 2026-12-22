//! The xDS client: watches resources on the management servers of a
//! bootstrap, over ADS.
//!
//! An [`XdsClient`] lives on one slot (it is `!Send`). Each management
//! server gets one ADS stream, run by a driver task that owns the protocol
//! state (subscriptions, cache, versions and nonces, timers). Watches are
//! cheap handles that receive [`WatchUpdate`]s; dropping the last watch of
//! a resource unsubscribes it.
//!
//! ```no_run
//! use grpc_compio_xds::bootstrap::Bootstrap;
//! use grpc_compio_xds::client::{WatchUpdate, XdsClient};
//! use grpc_compio_xds::resource::Listener;
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let client = XdsClient::new(Bootstrap::from_env()?);
//! let mut watch = client.watch::<Listener>("example.com");
//! while let Some(update) = watch.next().await {
//!     match update {
//!         WatchUpdate::Resource(listener) => println!("{listener:?}"),
//!         WatchUpdate::Error(e) => println!("no listener: {e}"),
//!         WatchUpdate::AmbientError(e) => println!("still using the last one: {e}"),
//!         _ => {}
//!     }
//! }
//! # Ok(())
//! # }
//! ```

mod metrics;
mod state;

pub use self::builder::XdsClientBuilder;
use self::driver::{Command, DumpReply, Shared, run_driver};
pub use self::error::XdsError;
use self::watch::WatchSlot;
pub use self::watch::{ResourceWatch, WatchUpdate};
pub(crate) use self::xds_client::channel_for;
pub use self::xds_client::{DEFAULT_DOES_NOT_EXIST_TIMEOUT, XdsClient};
use self::xds_client::{Inner, node_pb};
pub use state::{ResourceDump, ResourceStatus};

mod builder;
mod driver;
mod error;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod tls_tests;
mod watch;
mod xds_client;

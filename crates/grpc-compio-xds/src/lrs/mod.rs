//! LRS: load reporting to the management server ([gRFC A27]).
//!
//! An [`LrsClient`] streams the load of the clusters that report load
//! (`lrs_server` set to `self` in CDS) to the client's management server, as
//! counted by the `xds_cluster_impl_experimental` policy in a [`LoadStore`]:
//! per locality, the calls issued, succeeded, failed and in progress, and the
//! calls dropped by category. The server says which clusters to report and
//! how often.
//!
//! [gRFC A27]: https://github.com/grpc/proposal/blob/master/A27-xds-global-load-balancing.md
//!
//! [`LoadStore`]: crate::lb::LoadStore

mod state;

pub use self::lrs_client::LrsClient;

mod lrs_client;
#[cfg(test)]
mod tests;

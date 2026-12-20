//! What can go wrong setting up ALTS.

/// An ALTS setting that can't be used.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum AltsError {
    /// The handshaker service address doesn't parse as an endpoint.
    #[error("invalid ALTS handshaker service address {address:?}: {source}")]
    InvalidHandshakerAddress {
        /// The address given.
        address: String,
        /// Why it doesn't parse.
        #[source]
        source: grpc_compio::transport::Error,
    },
}

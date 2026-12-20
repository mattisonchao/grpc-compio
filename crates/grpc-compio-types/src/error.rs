/// Why the error details of a status can't be read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum DetailsError {
    /// The status's details (`grpc-status-details-bin`) are not an encoded
    /// `google.rpc.Status`.
    #[error("the status details are not a google.rpc.Status")]
    Status(#[source] prost::DecodeError),
    /// A detail names a standard error detail type, but its bytes don't
    /// decode as that type.
    #[error("the status detail of type {type_url} doesn't decode")]
    Detail {
        /// The detail's type URL.
        type_url: String,
        /// Why it doesn't decode.
        #[source]
        source: prost::DecodeError,
    },
}

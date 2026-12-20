/// Why [`Builder::build`](super::Builder::build) failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum Error {
    /// A descriptor's protobuf encoding is malformed.
    #[error("a file descriptor set could not be decoded")]
    DecodeError(#[from] prost::DecodeError),
    /// A descriptor lacks something reflection needs, such as a name.
    #[error("unusable file descriptor set: {0}")]
    InvalidFileDescriptorSet(String),
}

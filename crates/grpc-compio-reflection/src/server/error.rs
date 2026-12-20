use std::fmt;

/// Why [`Builder::build`](super::Builder::build) failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// A descriptor's protobuf encoding is malformed.
    DecodeError(prost::DecodeError),
    /// A descriptor lacks something reflection needs, such as a name.
    InvalidFileDescriptorSet(String),
}

impl From<prost::DecodeError> for Error {
    fn from(err: prost::DecodeError) -> Self {
        Error::DecodeError(err)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::DecodeError(_) => f.write_str("a file descriptor set could not be decoded"),
            Error::InvalidFileDescriptorSet(reason) => {
                write!(f, "unusable file descriptor set: {reason}")
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::DecodeError(err) => Some(err),
            Error::InvalidFileDescriptorSet(_) => None,
        }
    }
}

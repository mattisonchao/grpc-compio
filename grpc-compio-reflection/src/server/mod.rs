//! Building and serving the reflection service.

use std::fmt;
use std::sync::Arc;

use prost::Message;
use prost_types::FileDescriptorSet;

mod index;
mod version;

use index::Index;

/// The `grpc.reflection.v1` service.
pub mod v1 {
    pub use super::version::v1::*;
}

/// The `grpc.reflection.v1alpha` service.
pub mod v1alpha {
    pub use super::version::v1alpha::*;
}

/// Collects the descriptors a reflection service will describe.
///
/// ```
/// use grpc_compio_reflection::server::Builder;
///
/// let reflection = Builder::configure()
///     .register_encoded_file_descriptor_set(grpc_compio_health::pb::FILE_DESCRIPTOR_SET)
///     .build()
///     .expect("the health descriptors are valid");
/// // Then, on every core that serves:
/// let (v1, v1alpha) = (reflection.v1(), reflection.v1alpha());
/// # drop((v1, v1alpha));
/// ```
#[derive(Debug)]
pub struct Builder<'b> {
    encoded: Vec<&'b [u8]>,
    decoded: Vec<FileDescriptorSet>,
    describe_self: bool,
    /// `None` lists every service found in the descriptors.
    listed: Option<Vec<String>>,
}

impl<'b> Builder<'b> {
    /// Starts with no descriptors. The reflection service describes itself
    /// unless told otherwise.
    pub fn configure() -> Self {
        Builder {
            encoded: Vec::new(),
            decoded: Vec::new(),
            describe_self: true,
            listed: None,
        }
    }

    /// Adds already decoded descriptors. Decoding has dropped any custom
    /// options they had, so prefer
    /// [`register_encoded_file_descriptor_set`](Self::register_encoded_file_descriptor_set)
    /// when the encoded form is at hand.
    pub fn register_file_descriptor_set(mut self, file_descriptor_set: FileDescriptorSet) -> Self {
        self.decoded.push(file_descriptor_set);
        self
    }

    /// Adds an encoded `FileDescriptorSet`, such as the file
    /// `prost_build::Config::file_descriptor_set_path` produces. Clients
    /// receive each file's bytes unchanged, custom options and all.
    ///
    /// When two registrations contain a file of the same name, the encoded
    /// one is kept, and otherwise the first.
    pub fn register_encoded_file_descriptor_set(
        mut self,
        encoded_file_descriptor_set: &'b [u8],
    ) -> Self {
        self.encoded.push(encoded_file_descriptor_set);
        self
    }

    /// Whether the reflection service lists and describes itself. Defaults
    /// to `true`.
    pub fn include_reflection_service(mut self, include: bool) -> Self {
        self.describe_self = include;
        self
    }

    /// Makes `ListServices` answer with an explicit list instead of every
    /// service in the descriptors; call once per fully qualified name
    /// (`package.Service`).
    pub fn with_service_name(mut self, name: impl Into<String>) -> Self {
        self.listed.get_or_insert_with(Vec::new).push(name.into());
        self
    }

    /// Indexes everything registered. Fails if a descriptor set can't be
    /// decoded or is missing a name it needs.
    pub fn build(self) -> Result<Reflection, Error> {
        let list_found = self.listed.is_none();
        let mut index = Index::default();
        for set in self.encoded {
            index.add_encoded_set(set, list_found)?;
        }
        for set in self.decoded {
            for file in set.file {
                let bytes = file.encode_to_vec();
                index.add_file(&file, bytes, list_found)?;
            }
        }
        if let Some(names) = self.listed {
            index.set_services(names);
        }
        if self.describe_self {
            index.add_encoded_set(crate::pb::v1::FILE_DESCRIPTOR_SET, false)?;
            index.add_encoded_set(crate::pb::v1alpha::FILE_DESCRIPTOR_SET, false)?;
        }
        Ok(Reflection {
            index: Arc::new(index),
            describe_self: self.describe_self,
        })
    }

    /// Shorthand for [`build`](Self::build) then [`Reflection::v1`].
    pub fn build_v1(self) -> Result<v1::ServerReflectionServer<v1::ReflectionService>, Error> {
        self.build().map(|reflection| reflection.v1())
    }

    /// Shorthand for [`build`](Self::build) then [`Reflection::v1alpha`].
    pub fn build_v1alpha(
        self,
    ) -> Result<v1alpha::ServerReflectionServer<v1alpha::ReflectionService>, Error> {
        self.build().map(|reflection| reflection.v1alpha())
    }
}

/// The indexed descriptors.
///
/// Build it once; it is `Send + Sync` and cloning it is cheap. Each core
/// then makes its own servers with [`v1`](Self::v1) and
/// [`v1alpha`](Self::v1alpha).
#[derive(Debug, Clone)]
pub struct Reflection {
    index: Arc<Index>,
    describe_self: bool,
}

impl Reflection {
    /// A `grpc.reflection.v1` server for the calling core.
    pub fn v1(&self) -> v1::ServerReflectionServer<v1::ReflectionService> {
        v1::ServerReflectionServer::new(v1::ReflectionService::new(
            Arc::clone(&self.index),
            self.describe_self,
        ))
    }

    /// A `grpc.reflection.v1alpha` server for the calling core.
    pub fn v1alpha(&self) -> v1alpha::ServerReflectionServer<v1alpha::ReflectionService> {
        v1alpha::ServerReflectionServer::new(v1alpha::ReflectionService::new(
            Arc::clone(&self.index),
            self.describe_self,
        ))
    }
}

/// Why [`Builder::build`] failed.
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

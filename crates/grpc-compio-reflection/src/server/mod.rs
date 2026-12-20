//! Building and serving the reflection service.

mod index;
mod version;

pub use self::builder::Builder;
pub use self::error::Error;
pub use self::reflection::Reflection;

/// The `grpc.reflection.v1` service.
pub mod v1 {
    pub use super::version::v1::*;
}

/// The `grpc.reflection.v1alpha` service.
pub mod v1alpha {
    pub use super::version::v1alpha::*;
}
mod builder;
mod error;
mod reflection;

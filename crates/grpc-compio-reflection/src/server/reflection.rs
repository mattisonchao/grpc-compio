use std::sync::Arc;

use super::index::Index;
use super::{v1, v1alpha};

/// The indexed descriptors.
///
/// Build it once; it is `Send + Sync` and cloning it is cheap. Each slot
/// then makes its own servers with [`v1`](Self::v1) and
/// [`v1alpha`](Self::v1alpha).
#[derive(Debug, Clone)]
pub struct Reflection {
    pub(super) index: Arc<Index>,
    pub(super) describe_self: bool,
}

impl Reflection {
    /// A `grpc.reflection.v1` server for the calling slot.
    pub fn v1(&self) -> v1::ServerReflectionServer<v1::ReflectionService> {
        v1::ServerReflectionServer::new(v1::ReflectionService::new(
            Arc::clone(&self.index),
            self.describe_self,
        ))
    }

    /// A `grpc.reflection.v1alpha` server for the calling slot.
    pub fn v1alpha(&self) -> v1alpha::ServerReflectionServer<v1alpha::ReflectionService> {
        v1alpha::ServerReflectionServer::new(v1alpha::ReflectionService::new(
            Arc::clone(&self.index),
            self.describe_self,
        ))
    }
}

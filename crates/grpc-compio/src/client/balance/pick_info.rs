use crate::metadata::MetadataMap;

/// The call a [`Picker`](super::Picker) picks a backend for.
#[derive(Debug)]
pub struct PickInfo<'a> {
    path: &'a str,
    metadata: &'a MetadataMap,
    extensions: &'a http::Extensions,
}

impl<'a> PickInfo<'a> {
    pub(crate) fn new(
        path: &'a str,
        metadata: &'a MetadataMap,
        extensions: &'a http::Extensions,
    ) -> Self {
        PickInfo {
            path,
            metadata,
            extensions,
        }
    }

    /// The request's extensions: per-call values set by the caller or an
    /// interceptor.
    pub fn extensions(&self) -> &'a http::Extensions {
        self.extensions
    }

    /// The method: `/package.Service/Method`.
    pub fn path(&self) -> &'a str {
        self.path
    }

    /// The call's metadata.
    pub fn metadata(&self) -> &'a MetadataMap {
        self.metadata
    }
}

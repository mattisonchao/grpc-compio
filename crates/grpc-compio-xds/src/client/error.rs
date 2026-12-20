use std::rc::Rc;

/// An error a watcher is told about. The last good resource, if any, stays
/// valid.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
#[must_use]
pub struct XdsError(pub(crate) Rc<str>);

impl XdsError {
    /// The message.
    pub fn message(&self) -> &str {
        &self.0
    }
}

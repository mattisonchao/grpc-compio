use std::fmt;

/// Why a resource was rejected.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
#[must_use]
pub struct ValidationError(String);

impl ValidationError {
    pub(crate) fn new(msg: impl Into<String>) -> Self {
        ValidationError(msg.into())
    }

    /// Prefixes the message with the field it came from.
    pub(crate) fn at(self, field: impl fmt::Display) -> Self {
        ValidationError(format!("{field}: {}", self.0))
    }

    /// The error message.
    pub fn message(&self) -> &str {
        &self.0
    }
}

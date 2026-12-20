use std::rc::Rc;

use grpc_compio::Code;

/// An error a watcher is told about, with a status code ([gRFC A88]):
/// `NotFound` when the resource does not exist, `PermissionDenied` or
/// another code the management server reported for it (xRFC TP3),
/// `InvalidArgument` when its last version was rejected, `Unavailable` when
/// the management server can't be reached or is too slow.
///
/// The code is for the watcher; calls that fail because of it fail with
/// `Unavailable`.
///
/// [gRFC A88]: https://github.com/grpc/proposal/blob/master/A88-xds-data-error-handling.md
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
#[must_use]
pub struct XdsError {
    code: Code,
    message: Rc<str>,
}

impl XdsError {
    pub(crate) fn new(code: Code, message: impl Into<Rc<str>>) -> Self {
        XdsError {
            code,
            message: message.into(),
        }
    }

    /// The status code.
    pub fn code(&self) -> Code {
        self.code
    }

    /// The message.
    pub fn message(&self) -> &str {
        &self.message
    }
}

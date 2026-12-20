/// A target that is not an `xds:` URI, or whose authority the bootstrap
/// does not know.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid xDS target {target:?}: {reason}")]
pub struct TargetError {
    pub(super) target: String,
    pub(super) reason: String,
}

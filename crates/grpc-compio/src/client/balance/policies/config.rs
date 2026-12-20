use super::registry::LbConfig;
use crate::Status;

/// The config of a policy as its concrete type, or an error naming the
/// policy that got it.
pub fn config_of<T: Clone + 'static>(config: &dyn LbConfig, policy: &str) -> Result<T, Status> {
    config
        .as_any()
        .downcast_ref::<T>()
        .cloned()
        .ok_or_else(|| Status::internal(format!("{policy} got a config for {}", config.name())))
}

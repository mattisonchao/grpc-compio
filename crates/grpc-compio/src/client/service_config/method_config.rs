use std::time::Duration;

use serde_json::{Map, Value};

use super::json::{Errors, field};
use super::policy::{HedgingPolicy, RetryPolicy};
use super::{json, policy};

/// The settings for the calls one `methodConfig` entry names.
///
/// Fields the entry leaves out are `None`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MethodConfig {
    pub(super) timeout: Option<Duration>,
    pub(super) wait_for_ready: Option<bool>,
    pub(super) max_request_message_bytes: Option<usize>,
    pub(super) max_response_message_bytes: Option<usize>,
    // At most one of the two is set.
    pub(super) retry_policy: Option<RetryPolicy>,
    pub(super) hedging_policy: Option<HedgingPolicy>,
}

impl MethodConfig {
    pub(super) fn read(entry: &Map<String, Value>, path: &str, errors: &mut Errors) -> Self {
        let mut config = MethodConfig::default();
        let read = |key: &str| json::get(entry, key).map(|value| (value, field(path, key)));
        if let Some((v, p)) = read("timeout") {
            config.timeout = json::duration(v, &p, errors);
        }
        if let Some((v, p)) = read("waitForReady") {
            config.wait_for_ready = json::boolean(v, &p, errors);
        }
        let size = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
        if let Some((v, p)) = read("maxRequestMessageBytes") {
            config.max_request_message_bytes = json::unsigned(v, &p, errors).map(size);
        }
        if let Some((v, p)) = read("maxResponseMessageBytes") {
            config.max_response_message_bytes = json::unsigned(v, &p, errors).map(size);
        }
        let retry = read("retryPolicy");
        let hedging = read("hedgingPolicy");
        if let Some((v, p)) = &retry {
            config.retry_policy = policy::read_retry_policy(v, p, errors);
        }
        if let Some((v, p)) = &hedging {
            config.hedging_policy = policy::read_hedging_policy(v, p, errors);
        }
        if let (Some(_), Some((_, p))) = (retry, hedging) {
            errors.add(&p, "cannot be set together with retryPolicy");
        }
        config
    }

    /// How failed calls are retried. Never set together with
    /// [`hedging_policy`](Self::hedging_policy).
    pub fn retry_policy(&self) -> Option<&RetryPolicy> {
        self.retry_policy.as_ref()
    }

    /// How calls are hedged. Never set together with
    /// [`retry_policy`](Self::retry_policy).
    pub fn hedging_policy(&self) -> Option<&HedgingPolicy> {
        self.hedging_policy.as_ref()
    }

    /// The deadline for calls, from when they start (`timeout`). A shorter
    /// deadline set on the call wins.
    pub fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    /// Whether calls wait for the channel to be ready instead of failing
    /// fast (`waitForReady`).
    pub fn wait_for_ready(&self) -> Option<bool> {
        self.wait_for_ready
    }

    /// The largest request message, in bytes (`maxRequestMessageBytes`).
    pub fn max_request_message_bytes(&self) -> Option<usize> {
        self.max_request_message_bytes
    }

    /// The largest response message, in bytes (`maxResponseMessageBytes`).
    pub fn max_response_message_bytes(&self) -> Option<usize> {
        self.max_response_message_bytes
    }
}

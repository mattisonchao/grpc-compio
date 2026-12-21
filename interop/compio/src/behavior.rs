//! The `rpc-behavior` request header of gRPC's xDS interop test server: a
//! test client asks the server to sleep, hang, fail, or succeed only on a
//! given retry attempt. The retry and hedging cases use it.
//!
//! Each value is a comma-separated list of options, applied in order; an
//! option may start with `hostname=<name> ` to apply only on that host.
//! `sleep-N` waits N seconds and goes on to the next option; the others end
//! the list: `keep-open` never answers, `error-code-N` fails with code N,
//! and `succeed-on-retry-attempt-N` answers normally when the call's
//! `grpc-previous-rpc-attempts` is N (and otherwise goes on).

use std::time::Duration;

/// The request header.
pub const RPC_BEHAVIOR: &str = "rpc-behavior";

/// The header a retried or hedged attempt carries: how many attempts came
/// before it.
pub const PREVIOUS_ATTEMPTS: &str = "grpc-previous-rpc-attempts";

/// One step the server takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// Wait, then go on.
    Sleep(Duration),
    /// Never answer.
    KeepOpen,
    /// Fail with this status code.
    Fail(i32),
}

/// What the server does with a call: steps to take, in order, then answer
/// normally unless a step ended the call.
///
/// `values` are the `rpc-behavior` header's values, `previous_attempts` the
/// call's `grpc-previous-rpc-attempts` (0 when absent) and `hostname` the
/// server's host name. Unknown options are ignored.
pub fn plan<'a>(
    values: impl IntoIterator<Item = &'a str>,
    previous_attempts: u32,
    hostname: &str,
) -> Vec<Step> {
    let mut steps = Vec::new();
    for option in values.into_iter().flat_map(|v| v.split(',')) {
        let mut option = option.trim();
        if let Some(rest) = option.strip_prefix("hostname=") {
            let Some((host, rest)) = rest.split_once(' ') else {
                continue;
            };
            if host != hostname {
                continue;
            }
            option = rest.trim();
        }
        if let Some(n) = option.strip_prefix("sleep-") {
            if let Ok(secs) = n.parse() {
                steps.push(Step::Sleep(Duration::from_secs(secs)));
            }
        } else if option == "keep-open" {
            steps.push(Step::KeepOpen);
            break;
        } else if let Some(n) = option.strip_prefix("error-code-") {
            if let Ok(code) = n.parse() {
                steps.push(Step::Fail(code));
                break;
            }
        } else if let Some(n) = option.strip_prefix("succeed-on-retry-attempt-")
            && n.parse() == Ok(previous_attempts)
        {
            break;
        }
    }
    steps
}

#[cfg(test)]
mod tests;

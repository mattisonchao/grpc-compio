use std::cell::Cell;
use std::fmt;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::metadata::MetadataMap;
use grpc_compio::{Request, Status, rt};

use super::config::{Fault, FaultConfig};

/// Applies a [`FaultConfig`] to calls and counts the faults active.
///
/// Cheap to clone; clones share the count. `!Send`: one per core, like
/// the channels it serves, so `max_active_faults` holds per core.
#[derive(Clone)]
pub struct FaultInjector {
    config: FaultConfig,
    active: Rc<Cell<u32>>,
}

impl fmt::Debug for FaultInjector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FaultInjector")
            .field("config", &self.config)
            .field("active", &self.active.get())
            .finish()
    }
}

/// A fault being injected into one call. It counts as active until it is
/// dropped: keep it for as long as the call runs.
#[derive(Debug)]
pub struct ActiveFault {
    /// What to do to the call.
    pub fault: Fault,
    active: Rc<Cell<u32>>,
}

impl Drop for ActiveFault {
    fn drop(&mut self) {
        self.active.set(self.active.get() - 1);
    }
}

impl FaultInjector {
    /// An injector for `config`.
    pub fn new(config: FaultConfig) -> Self {
        FaultInjector {
            config,
            active: Rc::new(Cell::new(0)),
        }
    }

    /// The configuration.
    pub fn config(&self) -> &FaultConfig {
        &self.config
    }

    /// How many faults are active.
    pub fn active(&self) -> u32 {
        self.active.get()
    }

    /// The fault for a call with `metadata` starting now, or `None` when it
    /// gets none (by chance, for lack of a fault header, or because
    /// `max_active_faults` are active).
    pub fn start(&self, metadata: &MetadataMap) -> Option<ActiveFault> {
        if self
            .config
            .max_active_faults
            .is_some_and(|max| self.active.get() >= max)
        {
            return None;
        }
        let fault = self
            .config
            .decide(metadata, &mut |n| (rt::random_u64() % u64::from(n)) as u32);
        if fault.is_none() {
            return None;
        }
        self.active.set(self.active.get() + 1);
        Some(ActiveFault {
            fault,
            active: self.active.clone(),
        })
    }

    /// Applies the fault of a call with `request` (if any): waits out its
    /// delay, cutting the call's timeout by the time waited or failing it
    /// `DeadlineExceeded` when the delay would outlast it, then fails it
    /// if it is aborted. Returns the active fault to keep while the call
    /// runs.
    pub async fn apply(&self, request: &mut Request<()>) -> Result<Option<ActiveFault>, Status> {
        let Some(active) = self.start(request.metadata()) else {
            return Ok(None);
        };
        if let Some(delay) = active.fault.delay {
            let timeout = request
                .metadata()
                .get("grpc-timeout")
                .and_then(|v| decode_timeout(v.as_encoded_bytes()));
            match timeout {
                Some(timeout) if timeout <= delay => {
                    rt::sleep(timeout).await;
                    return Err(Status::deadline_exceeded(
                        "the deadline passed during an injected delay",
                    ));
                }
                Some(timeout) => {
                    rt::sleep(delay).await;
                    request.set_timeout(timeout - delay);
                }
                None => rt::sleep(delay).await,
            }
        }
        if let Some(status) = &active.fault.abort {
            return Err(status.clone());
        }
        Ok(Some(active))
    }
}

/// A `grpc-timeout` value: up to 8 digits and a unit (`H`, `M`, `S`, `m`,
/// `u` or `n`).
fn decode_timeout(value: &[u8]) -> Option<Duration> {
    let (&unit, digits) = value.split_last()?;
    if digits.is_empty() || digits.len() > 8 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let n: u64 = std::str::from_utf8(digits).ok()?.parse().ok()?;
    Some(match unit {
        b'H' => Duration::from_secs(n * 3600),
        b'M' => Duration::from_secs(n * 60),
        b'S' => Duration::from_secs(n),
        b'm' => Duration::from_millis(n),
        b'u' => Duration::from_micros(n),
        b'n' => Duration::from_nanos(n),
        _ => return None,
    })
}

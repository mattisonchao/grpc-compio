//! Fault injection for grpc-compio clients (gRFC A33): delay calls, or
//! fail them before they reach the server, for a share of calls, with
//! the semantics of xDS's `HTTPFault` filter.
//!
//! The pieces are separate so a call filter can host them:
//!
//! - [`FaultConfig`]: the filter's configuration, built in code (an xDS
//!   client builds it from the `HTTPFault` proto).
//! - [`FaultConfig::decide`]: the fault for one call, from its metadata
//!   and a random source. Plain logic.
//! - [`FaultInjector`]: decides for each call and counts the faults
//!   active, for `max_active_faults`.
//! - [`FaultChannel`]: a channel wrapper applying an injector to every
//!   call: it waits out the delay (within the call's deadline), then
//!   fails the call or starts it.

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod config;

use std::cell::Cell;
use std::fmt;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::{ClientStream, GrpcService};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::{Request, Status, rt};

pub use config::{
    ABORT_GRPC_HEADER, ABORT_HTTP_HEADER, ABORT_PERCENTAGE_HEADER, AbortSource, DELAY_HEADER,
    DELAY_PERCENTAGE_HEADER, DelaySource, Denominator, Fault, FaultAbort, FaultConfig, FaultDelay,
    FractionalPercent,
};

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

/// A channel (or any [`GrpcService`]) injecting faults into the calls
/// made on it. An injected fault counts as active until the call ends.
#[derive(Clone, Debug)]
pub struct FaultChannel<S> {
    inner: S,
    injector: FaultInjector,
}

impl<S> FaultChannel<S> {
    /// Wraps `inner`, injecting `injector`'s faults.
    pub fn new(inner: S, injector: FaultInjector) -> Self {
        FaultChannel { inner, injector }
    }

    /// The wrapped channel.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// The injector.
    pub fn injector(&self) -> &FaultInjector {
        &self.injector
    }
}

impl<S: GrpcService> GrpcService for FaultChannel<S> {
    async fn call(
        &self,
        path: &str,
        mut request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let active = self.injector.apply(&mut request).await?;
        let stream = self.inner.call(path, request, max_response_size).await?;
        if let Some(active) = active {
            stream.on_end(move |_| drop(active));
        }
        Ok(stream)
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

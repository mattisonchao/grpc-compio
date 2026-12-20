//! The sites: what grpc-compio's client and server ask at each.

use std::rc::Rc;
use std::time::Duration;

use compio_sim::buggify;

use super::registry::{Handle, Registry};
use super::rule::{Fault, Site};
use crate::Status;

/// What a site does when a rule fires.
#[derive(Debug)]
// A client-only build never resets a stream.
#[cfg_attr(not(feature = "server"), allow(dead_code))]
pub(crate) enum Act {
    /// End the call with this status.
    Fail(Status),
    /// Wait this long, or forever (`None`, a stall), within the call's
    /// deadline.
    Wait(Option<Duration>),
    /// Reset the stream with this HTTP/2 error code, or close the
    /// connection.
    Reset(u32),
    /// Tell the connection to go away.
    GoAway,
}

impl From<Fault> for Act {
    fn from(fault: Fault) -> Self {
        match fault {
            Fault::Status(status) => Act::Fail(status),
            Fault::Delay(delay) => Act::Wait(Some(delay)),
            Fault::Reset(code) => Act::Reset(code),
            Fault::GoAway => Act::GoAway,
            Fault::Stall => Act::Wait(None),
            // The RPC sites never take these (`Rule::check` refuses them).
            Fault::Io(_) | Fault::Short => Act::Wait(Some(Duration::ZERO)),
        }
    }
}

/// The simulation's registry, if a rule for `site` was ever injected.
fn registry(site: Site) -> Option<Rc<Registry>> {
    buggify::value::<Handle>(site.name()).map(|Handle(registry)| registry)
}

fn decide(site: Site, method: Option<&str>) -> Option<Act> {
    registry(site)?.decide(site, method).map(Act::from)
}

/// `grpc.client.call`, for a call to `path`.
#[cfg_attr(not(feature = "client"), allow(dead_code))]
pub(crate) fn client_call(path: &str) -> Option<Act> {
    decide(Site::ClientCall, Some(path))
}

/// `grpc.server.call`, for a call to `path`.
#[cfg_attr(not(feature = "server"), allow(dead_code))]
pub(crate) fn server_call(path: &str) -> Option<Act> {
    decide(Site::ServerCall, Some(path))
}

/// `grpc.server.connection`.
#[cfg_attr(not(feature = "server"), allow(dead_code))]
pub(crate) fn server_connection() -> Option<Act> {
    decide(Site::ServerConnection, None)
}

/// `grpc.client.message` for each message of a call to `path`; `None` if no
/// rule for it was ever injected.
#[cfg_attr(not(feature = "client"), allow(dead_code))]
pub(crate) fn client_messages(path: &str) -> Option<MessageFaults> {
    MessageFaults::new(Site::ClientMessage, path)
}

/// `grpc.server.message` for each message of a call to `path`; `None` if no
/// rule for it was ever injected.
#[cfg_attr(not(feature = "server"), allow(dead_code))]
pub(crate) fn server_messages(path: &str) -> Option<MessageFaults> {
    MessageFaults::new(Site::ServerMessage, path)
}

/// The message site of one call.
pub(crate) struct MessageFaults {
    site: Site,
    method: Rc<str>,
    registry: Rc<Registry>,
}

impl MessageFaults {
    fn new(site: Site, path: &str) -> Option<Self> {
        Some(Self {
            site,
            method: path.into(),
            registry: registry(site)?,
        })
    }

    /// What happens to the call's next message.
    pub(crate) fn next(&self) -> Option<Act> {
        self.registry
            .decide(self.site, Some(&self.method))
            .map(Act::from)
    }
}

/// The fault of the first rule that fires at `site`, for a call to `method`
/// (`None` at a site outside calls), on the calling task's machine; `None`
/// when no rule fires, or none was ever injected for `site` (which draws
/// nothing). For sites outside grpc-compio, such as `grpc.xds.update`.
#[doc(hidden)]
pub fn hit(site: Site, method: Option<&str>) -> Option<Fault> {
    decide_fault(site, method)
}

fn decide_fault(site: Site, method: Option<&str>) -> Option<Fault> {
    registry(site)?.decide(site, method)
}

/// An I/O error of `kind`, as a fault injects it.
fn injected(kind: std::io::ErrorKind) -> std::io::Error {
    std::io::Error::new(kind, "injected by rt::sim::fault")
}

/// At a dial, an accept or a TLS handshake (`site`): fails, waits or stalls
/// as a rule says, before the operation starts.
#[allow(dead_code, reason = "each site is used by some features")]
pub(crate) async fn io_step(site: Site) -> std::io::Result<()> {
    match decide_fault(site, None) {
        Some(Fault::Io(kind)) => Err(injected(kind)),
        // compio's own timer: `rt::sleep` is the `grpc.timer` site.
        Some(Fault::Delay(delay)) => {
            compio::time::sleep(delay).await;
            Ok(())
        }
        Some(Fault::Stall) => std::future::pending().await,
        _ => Ok(()),
    }
}

/// What a read or a write does at `site`.
pub(crate) enum IoAct {
    /// Fail with this error.
    Fail(std::io::Error),
    /// Move at most one byte.
    Short,
}

/// `grpc.transport.read` or `grpc.transport.write`, once the operation is
/// ready to move bytes.
pub(crate) fn io(site: Site) -> Option<IoAct> {
    match decide_fault(site, None)? {
        Fault::Io(kind) => Some(IoAct::Fail(injected(kind))),
        Fault::Short => Some(IoAct::Short),
        _ => None,
    }
}

/// `grpc.timer`: how late a timer starting now fires.
pub(crate) fn timer_delay() -> Duration {
    match decide_fault(Site::Timer, None) {
        Some(Fault::Delay(delay)) => delay,
        _ => Duration::ZERO,
    }
}

//! Fault rules: which fault, at which site, for which calls.

use std::fmt;
use std::time::Duration;

use compio_sim::machine::Machine;

use crate::Status;

/// A named place in grpc-compio where faults happen. See the
/// [module docs](super) for where each is and which faults it takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum Site {
    /// `grpc.client.call`: a call starts, before it picks a connection.
    ClientCall,
    /// `grpc.client.message`: before each request message the client sends.
    ClientMessage,
    /// `grpc.server.call`: a call arrives at a server, before its handler.
    ServerCall,
    /// `grpc.server.message`: each request message a handler reads.
    ServerMessage,
    /// `grpc.server.connection`: a server accepts a connection.
    ServerConnection,
    /// `grpc.client.connect`: the client dials an address over TCP or QUIC.
    ClientConnect,
    /// `grpc.server.accept`: a server's listener accepts the next connection.
    ServerAccept,
    /// `grpc.transport.read`: a read from a TCP or Unix socket.
    Read,
    /// `grpc.transport.write`: a write to a TCP or Unix socket.
    Write,
    /// `grpc.timer`: a timer starts (`rt::sleep`, `sleep_until`,
    /// `timeout`, `timeout_at`).
    Timer,
    /// `grpc.tls.handshake`: a TLS handshake starts, on the client or the
    /// server.
    TlsHandshake,
    /// `grpc.client.stream`: a call's response headers or message arrive at
    /// the client, over HTTP/2 or HTTP/3.
    ClientStream,
    /// `grpc.client.pick`: the load balancer picks a connection for a call.
    ClientPick,
    /// `grpc.client.attempt`: an attempt of a call after the first starts (a
    /// retry, a hedge or a transparent retry), before its stream opens. The
    /// first attempt is `grpc.client.call`'s.
    ClientAttempt,
    /// `grpc.xds.update`: an xDS client receives a resource update.
    XdsUpdate,
    /// `grpc.server.shutdown`: a server connection starts draining (over
    /// HTTP/2).
    ServerShutdown,
}

impl Site {
    /// Every site.
    pub const ALL: [Site; 16] = [
        Site::ClientCall,
        Site::ClientMessage,
        Site::ServerCall,
        Site::ServerMessage,
        Site::ServerConnection,
        Site::ClientConnect,
        Site::ServerAccept,
        Site::Read,
        Site::Write,
        Site::Timer,
        Site::TlsHandshake,
        Site::ClientStream,
        Site::ClientPick,
        Site::ClientAttempt,
        Site::XdsUpdate,
        Site::ServerShutdown,
    ];

    /// The RPC-level sites, which [`chaos`](super::chaos) covers.
    pub const RPC: [Site; 5] = [
        Site::ClientCall,
        Site::ClientMessage,
        Site::ServerCall,
        Site::ServerMessage,
        Site::ServerConnection,
    ];

    /// The site's stable name, which is also its compio-sim failpoint's.
    pub fn name(self) -> &'static str {
        match self {
            Site::ClientCall => "grpc.client.call",
            Site::ClientMessage => "grpc.client.message",
            Site::ServerCall => "grpc.server.call",
            Site::ServerMessage => "grpc.server.message",
            Site::ServerConnection => "grpc.server.connection",
            Site::ClientConnect => "grpc.client.connect",
            Site::ServerAccept => "grpc.server.accept",
            Site::Read => "grpc.transport.read",
            Site::Write => "grpc.transport.write",
            Site::Timer => "grpc.timer",
            Site::TlsHandshake => "grpc.tls.handshake",
            Site::ClientStream => "grpc.client.stream",
            Site::ClientPick => "grpc.client.pick",
            Site::ClientAttempt => "grpc.client.attempt",
            Site::XdsUpdate => "grpc.xds.update",
            Site::ServerShutdown => "grpc.server.shutdown",
        }
    }

    /// Whether the site is in a call, so a rule can match its method.
    fn has_method(self) -> bool {
        matches!(
            self,
            Site::ClientCall
                | Site::ClientMessage
                | Site::ServerCall
                | Site::ServerMessage
                | Site::ClientStream
                | Site::ClientPick
                | Site::ClientAttempt
        )
    }

    /// Whether the site can inject `fault`.
    pub(super) fn takes(self, fault: &Fault) -> bool {
        use Fault::*;
        matches!(
            (self, fault),
            (Site::ClientCall, Status(_) | Delay(_) | Stall)
                | (Site::ClientMessage, Status(_) | Delay(_))
                | (Site::ServerCall, Status(_) | Delay(_) | Reset(_) | Stall)
                | (Site::ServerMessage, Status(_) | Reset(_))
                | (Site::ServerConnection, Delay(_) | Reset(_) | Stall | GoAway)
                | (Site::ClientConnect, Io(_) | Delay(_) | Stall)
                | (Site::ServerAccept, Io(_))
                | (Site::Read | Site::Write, Io(_) | Short)
                | (Site::Timer, Delay(_))
                | (Site::TlsHandshake, Io(_) | Delay(_) | Stall)
                | (Site::ClientStream, Reset(_) | GoAway)
                | (Site::ClientPick, Status(_))
                | (Site::ClientAttempt, Status(_) | Delay(_))
                | (Site::XdsUpdate, Status(_))
                | (Site::ServerShutdown, Reset(_))
        )
    }
}

impl std::str::FromStr for Site {
    type Err = FaultError;

    /// The site named `name`, such as `grpc.server.call`.
    fn from_str(name: &str) -> Result<Self, FaultError> {
        Site::ALL
            .into_iter()
            .find(|site| site.name() == name)
            .ok_or_else(|| FaultError::UnknownSite(name.to_owned()))
    }
}

impl fmt::Display for Site {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// What happens at a site when a rule fires.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Fault {
    /// The call ends with this status: at a client site without reaching a
    /// server, at a server site as the server's answer.
    Status(Status),
    /// The call, message or connection waits this long first, within the
    /// call's deadline. At `grpc.timer`, the timer fires this much late.
    Delay(Duration),
    /// The server resets the call's stream with this HTTP/2 error code
    /// (`RST_STREAM`; 8 is `CANCEL`). At `grpc.server.connection`, the
    /// connection is closed before HTTP/2 starts; at `grpc.server.shutdown`,
    /// it is closed at once instead of draining. At `grpc.client.stream`, the
    /// client takes the call's stream as reset by the server with this code.
    Reset(u32),
    /// The server tells the connection to go away (`GOAWAY`) as soon as
    /// HTTP/2 starts: the client opens no new calls on it. At
    /// `grpc.client.stream`, the client takes the connection as told to go
    /// away: the call goes on, and new calls use another connection.
    GoAway,
    /// Nothing happens, ever: the call waits until its deadline or until it
    /// is cancelled; a connection is held open without a word.
    Stall,
    /// The I/O operation (a dial, an accept, a read, a write, a TLS
    /// handshake) fails with an error of this kind.
    Io(std::io::ErrorKind),
    /// A read or a write moves at most one byte: the peer sees the bytes
    /// in tiny pieces, as a slow or fragmenting network delivers them.
    Short,
}

impl Fault {
    /// The fault's kind, for errors.
    pub(super) fn kind(&self) -> &'static str {
        match self {
            Fault::Status(_) => "Status",
            Fault::Delay(_) => "Delay",
            Fault::Reset(_) => "Reset",
            Fault::GoAway => "GoAway",
            Fault::Stall => "Stall",
            Fault::Io(_) => "Io",
            Fault::Short => "Short",
        }
    }
}

/// A fault at a site, for the calls and machines that match: what
/// [`inject`](super::inject) takes.
#[derive(Debug, Clone)]
#[must_use = "a rule does nothing until it is injected"]
pub struct Rule {
    pub(super) site: Site,
    pub(super) fault: Fault,
    pub(super) method: Option<String>,
    pub(super) machine: Option<Machine>,
    pub(super) after: u64,
    pub(super) probability: f64,
    pub(super) times: Option<u64>,
}

impl Rule {
    /// `fault` at every call (or connection) reaching `site`, until the
    /// rule is removed.
    pub fn new(site: Site, fault: Fault) -> Self {
        Self {
            site,
            fault,
            method: None,
            machine: None,
            after: 0,
            probability: 1.0,
            times: None,
        }
    }

    /// Only calls to `method`, a full path such as `/kv.Kv/Put`. A
    /// connection has no method: [`inject`](super::inject) refuses it at
    /// `grpc.server.connection`.
    pub fn method(mut self, method: impl Into<String>) -> Self {
        self.method = Some(method.into());
        self
    }

    /// Only on `machine`: where the client or the server reaching the site
    /// runs. Takes a cluster `Node` or a compio-sim `Machine`.
    pub fn on(mut self, machine: impl Into<Machine>) -> Self {
        self.machine = Some(machine.into());
        self
    }

    /// Lets the first `n` matches through; the rule fires from the one
    /// after.
    pub fn after(mut self, n: u64) -> Self {
        self.after = n;
        self
    }

    /// Fires each match with probability `p`, drawn from the seed (1 by
    /// default, which draws nothing).
    pub fn probability(mut self, p: f64) -> Self {
        self.probability = p;
        self
    }

    /// Fires at most `n` times, then lets everything through.
    pub fn times(mut self, n: u64) -> Self {
        self.times = Some(n);
        self
    }

    /// Why the rule can't be injected, if it can't.
    pub(super) fn check(&self) -> Result<(), FaultError> {
        if !self.site.takes(&self.fault) {
            return Err(FaultError::Unsupported {
                site: self.site,
                fault: self.fault.kind(),
            });
        }
        if self.method.is_some() && !self.site.has_method() {
            return Err(FaultError::NoMethod(self.site));
        }
        if !(0.0..=1.0).contains(&self.probability) {
            return Err(FaultError::Probability(self.probability));
        }
        Ok(())
    }
}

/// An injected rule, to [`remove`](super::remove) it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RuleId(pub(super) u64);

/// Why a rule couldn't be injected.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum FaultError {
    /// Faults are injected only inside a compio-sim simulation.
    #[error("RPC faults are injected only inside a compio-sim simulation")]
    NotSimulated,
    /// The site can't inject that fault; the module docs list what each
    /// site takes.
    #[error("{site} can't inject {fault}")]
    Unsupported {
        /// The rule's site.
        site: Site,
        /// The fault's kind, such as `GoAway`.
        fault: &'static str,
    },
    /// The rule matches a method at a site that has none.
    #[error("{0} has no method to match")]
    NoMethod(Site),
    /// No site has that name.
    #[error("no RPC fault site is named {0:?}")]
    UnknownSite(String),
    /// The probability isn't between 0 and 1.
    #[error("a fault's probability is between 0 and 1, not {0}")]
    Probability(f64),
}

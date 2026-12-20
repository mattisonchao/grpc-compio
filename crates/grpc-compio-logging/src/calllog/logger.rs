/// Which side of a call logged an entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Logger {
    /// The client that made the call.
    Client,
    /// The server that served it.
    Server,
}

impl Logger {
    /// `CLIENT` or `SERVER`.
    pub fn as_str(self) -> &'static str {
        match self {
            Logger::Client => "CLIENT",
            Logger::Server => "SERVER",
        }
    }
}

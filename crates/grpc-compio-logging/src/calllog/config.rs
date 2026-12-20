//! Which calls a call log records: rules by method, with the events and
//! payload sizes to log.

use std::fmt;
use std::str::FromStr;

use serde_json::Value;

/// The kind of a logged event, as gRPC observability logging names them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventKind {
    /// The request headers.
    ClientHeader,
    /// The response headers.
    ServerHeader,
    /// A request message.
    ClientMessage,
    /// A response message.
    ServerMessage,
    /// The client ended the request.
    ClientHalfClose,
    /// The call's status and trailers.
    ServerTrailer,
    /// The call was cancelled.
    Cancel,
}

impl EventKind {
    /// Every kind, in the order a call's events come.
    pub const ALL: [EventKind; 7] = [
        EventKind::ClientHeader,
        EventKind::ClientMessage,
        EventKind::ClientHalfClose,
        EventKind::ServerHeader,
        EventKind::ServerMessage,
        EventKind::ServerTrailer,
        EventKind::Cancel,
    ];

    /// The name logs use: `CLIENT_HEADER`, `SERVER_TRAILER` and so on.
    pub fn as_str(self) -> &'static str {
        match self {
            EventKind::ClientHeader => "CLIENT_HEADER",
            EventKind::ServerHeader => "SERVER_HEADER",
            EventKind::ClientMessage => "CLIENT_MESSAGE",
            EventKind::ServerMessage => "SERVER_MESSAGE",
            EventKind::ClientHalfClose => "CLIENT_HALF_CLOSE",
            EventKind::ServerTrailer => "SERVER_TRAILER",
            EventKind::Cancel => "CANCEL",
        }
    }

    fn bit(self) -> u8 {
        1 << (self as u8)
    }
}

impl fmt::Display for EventKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for EventKind {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, ConfigError> {
        EventKind::ALL
            .into_iter()
            .find(|k| k.as_str() == s)
            .ok_or_else(|| ConfigError::Event(s.to_owned()))
    }
}

/// A set of [`EventKind`]s.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Events(u8);

impl Events {
    /// Every kind of event.
    pub const ALL: Events = Events(0x7f);
    /// No event.
    pub const NONE: Events = Events(0);

    /// This set and `kind`.
    pub fn with(self, kind: EventKind) -> Events {
        Events(self.0 | kind.bit())
    }

    /// This set without `kind`.
    pub fn without(self, kind: EventKind) -> Events {
        Events(self.0 & !kind.bit())
    }

    /// Whether `kind` is in the set.
    pub fn contains(self, kind: EventKind) -> bool {
        self.0 & kind.bit() != 0
    }
}

impl Default for Events {
    fn default() -> Self {
        Events::ALL
    }
}

impl FromIterator<EventKind> for Events {
    fn from_iter<I: IntoIterator<Item = EventKind>>(iter: I) -> Self {
        iter.into_iter().fold(Events::NONE, Events::with)
    }
}

impl fmt::Debug for Events {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set()
            .entries(EventKind::ALL.into_iter().filter(|k| self.contains(*k)))
            .finish()
    }
}

/// Methods a [`Rule`] applies to: `*` (every method), `pkg.Service/*`
/// (every method of a service) or `pkg.Service/Method`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MethodPattern(Pattern);

#[derive(Debug, Clone, PartialEq, Eq)]
enum Pattern {
    All,
    Service(String),
    Method(String),
}

impl MethodPattern {
    /// Whether the pattern matches `path` (`/pkg.Service/Method`, or the
    /// same without the leading `/`).
    pub fn matches(&self, path: &str) -> bool {
        let name = path.strip_prefix('/').unwrap_or(path);
        match &self.0 {
            Pattern::All => true,
            Pattern::Method(method) => name == method,
            Pattern::Service(service) => name
                .rsplit_once('/')
                .is_some_and(|(s, _)| s == service.as_str()),
        }
    }
}

impl FromStr for MethodPattern {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, ConfigError> {
        if s == "*" {
            return Ok(MethodPattern(Pattern::All));
        }
        let bad = || ConfigError::Method(s.to_owned());
        let (service, method) = s.split_once('/').ok_or_else(bad)?;
        let name = |p: &str| {
            !p.is_empty()
                && p.chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
        };
        if !name(service) {
            return Err(bad());
        }
        if method == "*" {
            Ok(MethodPattern(Pattern::Service(service.to_owned())))
        } else if name(method) {
            Ok(MethodPattern(Pattern::Method(s.to_owned())))
        } else {
            Err(bad())
        }
    }
}

impl fmt::Display for MethodPattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Pattern::All => f.write_str("*"),
            Pattern::Service(service) => write!(f, "{service}/*"),
            Pattern::Method(method) => f.write_str(method),
        }
    }
}

/// One rule of a [`Config`]: for calls to `methods`, log the `events`
/// with up to `max_metadata_bytes` of metadata and `max_message_bytes` of
/// each message, or, with `exclude`, log nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Rule {
    /// The methods the rule applies to.
    pub methods: Vec<MethodPattern>,
    /// The calls are not logged.
    pub exclude: bool,
    /// The events logged.
    pub events: Events,
    /// The most metadata bytes an entry keeps (a pair counts its key and
    /// value lengths). Entries are kept in order while they fit.
    pub max_metadata_bytes: usize,
    /// The most bytes of a message an entry keeps.
    pub max_message_bytes: usize,
}

impl Rule {
    /// A rule logging every event of calls to `methods`, without metadata
    /// or message bytes.
    pub fn new(methods: impl IntoIterator<Item = MethodPattern>) -> Self {
        Rule {
            methods: methods.into_iter().collect(),
            exclude: false,
            events: Events::ALL,
            max_metadata_bytes: 0,
            max_message_bytes: 0,
        }
    }

    /// A rule logging every event of every call, without metadata or
    /// message bytes.
    pub fn all() -> Self {
        Rule::new([MethodPattern(Pattern::All)])
    }

    /// A rule that keeps calls to `methods` out of the log.
    pub fn exclude(methods: impl IntoIterator<Item = MethodPattern>) -> Self {
        Rule {
            exclude: true,
            ..Rule::new(methods)
        }
    }

    /// Logs only `events`.
    pub fn events(mut self, events: Events) -> Self {
        self.events = events;
        self
    }

    /// Keeps up to `metadata` bytes of metadata and `message` bytes of
    /// each message.
    pub fn payloads(mut self, metadata: usize, message: usize) -> Self {
        self.max_metadata_bytes = metadata;
        self.max_message_bytes = message;
        self
    }

    fn matches(&self, path: &str) -> bool {
        self.methods.iter().any(|m| m.matches(path))
    }
}

/// Which calls a [`CallLog`](super::CallLog) records, separately for the
/// calls a client makes and those a server serves.
///
/// For each call, the first rule (in order) with a pattern matching its
/// method decides: an excluding rule, or no matching rule, means the call
/// is not logged.
///
/// [`Config::from_json`] reads the `cloud_logging` object of gRPC
/// observability's configuration, with an `events` list added to each
/// rule (every event when absent):
///
/// ```
/// use grpc_compio_logging::calllog::{Config, EventKind};
///
/// let config = Config::from_json(r#"{
///     "client_rpc_events": [
///         {"methods": ["pkg.Echo/Secret"], "exclude": true},
///         {"methods": ["pkg.Echo/*"], "max_metadata_bytes": 4096, "max_message_bytes": 256}
///     ],
///     "server_rpc_events": [
///         {"methods": ["*"], "events": ["CLIENT_HEADER", "SERVER_TRAILER"]}
///     ]
/// }"#).unwrap();
/// assert!(config.client_rule("/pkg.Echo/Secret").is_none());
/// assert_eq!(config.client_rule("/pkg.Echo/Say").unwrap().max_message_bytes, 256);
/// let server = config.server_rule("/any.Service/Call").unwrap();
/// assert!(!server.events.contains(EventKind::ClientMessage));
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Config {
    /// Rules for the calls a client makes.
    pub client: Vec<Rule>,
    /// Rules for the calls a server serves.
    pub server: Vec<Rule>,
}

/// Why a call log configuration is not valid.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum ConfigError {
    /// The JSON doesn't parse, or a field has the wrong type.
    #[error("invalid call log configuration: {0}")]
    Json(String),
    /// A method pattern is not `*`, `service/*` or `service/method`.
    #[error("invalid method pattern {0:?}")]
    Method(String),
    /// An event name is not one of `CLIENT_HEADER`, `SERVER_HEADER`,
    /// `CLIENT_MESSAGE`, `SERVER_MESSAGE`, `CLIENT_HALF_CLOSE`,
    /// `SERVER_TRAILER` or `CANCEL`.
    #[error("invalid event {0:?}")]
    Event(String),
}

impl Config {
    /// A configuration logging nothing.
    pub fn new() -> Self {
        Config::default()
    }

    /// Adds a rule for the calls a client makes, after the others.
    pub fn client(mut self, rule: Rule) -> Self {
        self.client.push(rule);
        self
    }

    /// Adds a rule for the calls a server serves, after the others.
    pub fn server(mut self, rule: Rule) -> Self {
        self.server.push(rule);
        self
    }

    /// The rule for client calls to `path`, unless they are not logged.
    pub fn client_rule(&self, path: &str) -> Option<&Rule> {
        pick(&self.client, path)
    }

    /// The rule for server calls to `path`, unless they are not logged.
    pub fn server_rule(&self, path: &str) -> Option<&Rule> {
        pick(&self.server, path)
    }

    /// Reads a configuration from JSON: an object with optional
    /// `client_rpc_events` and `server_rpc_events` lists of rules, each
    /// with `methods` (a list of patterns), and optionally `exclude`,
    /// `events` (a list of event names), `max_metadata_bytes` and
    /// `max_message_bytes` (0 when absent). Unknown fields are ignored.
    pub fn from_json(json: &str) -> Result<Config, ConfigError> {
        let value: Value =
            serde_json::from_str(json).map_err(|e| ConfigError::Json(e.to_string()))?;
        let object = value
            .as_object()
            .ok_or_else(|| json_error("the configuration is not an object"))?;
        Ok(Config {
            client: rules(object.get("client_rpc_events"))?,
            server: rules(object.get("server_rpc_events"))?,
        })
    }
}

fn pick<'a>(rules: &'a [Rule], path: &str) -> Option<&'a Rule> {
    rules
        .iter()
        .find(|rule| rule.matches(path))
        .filter(|rule| !rule.exclude)
}

fn json_error(what: &str) -> ConfigError {
    ConfigError::Json(what.to_owned())
}

fn rules(value: Option<&Value>) -> Result<Vec<Rule>, ConfigError> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let list = value
        .as_array()
        .ok_or_else(|| json_error("rpc events are not a list"))?;
    list.iter().map(rule).collect()
}

fn rule(value: &Value) -> Result<Rule, ConfigError> {
    let object = value
        .as_object()
        .ok_or_else(|| json_error("a rule is not an object"))?;
    let strings = |field: &str| -> Result<Vec<&str>, ConfigError> {
        match object.get(field) {
            None => Ok(Vec::new()),
            Some(list) => list
                .as_array()
                .ok_or_else(|| json_error(&format!("{field} is not a list")))?
                .iter()
                .map(|v| {
                    v.as_str()
                        .ok_or_else(|| json_error(&format!("{field} has a non-string")))
                })
                .collect(),
        }
    };
    let bytes = |field: &str| -> Result<usize, ConfigError> {
        match object.get(field) {
            None => Ok(0),
            Some(v) => v
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| json_error(&format!("{field} is not a non-negative integer"))),
        }
    };
    let methods = strings("methods")?
        .into_iter()
        .map(str::parse)
        .collect::<Result<Vec<MethodPattern>, _>>()?;
    let events = match object.get("events") {
        None => Events::ALL,
        Some(_) => strings("events")?
            .into_iter()
            .map(str::parse)
            .collect::<Result<Events, _>>()?,
    };
    let exclude = match object.get("exclude") {
        None => false,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| json_error("exclude is not a boolean"))?,
    };
    Ok(Rule {
        methods,
        exclude,
        events,
        max_metadata_bytes: bytes("max_metadata_bytes")?,
        max_message_bytes: bytes("max_message_bytes")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pattern(s: &str) -> MethodPattern {
        s.parse().unwrap()
    }

    #[test]
    fn patterns() {
        assert!(pattern("*").matches("/a.B/C"));
        assert!(pattern("a.B/*").matches("/a.B/C"));
        assert!(pattern("a.B/*").matches("a.B/C"));
        assert!(!pattern("a.B/*").matches("/a.BB/C"));
        assert!(pattern("a.B/C").matches("/a.B/C"));
        assert!(!pattern("a.B/C").matches("/a.B/D"));
        for bad in [
            "", "a.B", "/a.B/C", "a.B/", "*/C", "a.B/C/D", "a B/C", "-a.B/C/",
        ] {
            assert!(bad.parse::<MethodPattern>().is_err(), "{bad}");
        }
        for s in ["*", "a.B/*", "a.B/C"] {
            assert_eq!(pattern(s).to_string(), s);
        }
    }

    #[test]
    fn first_matching_rule_wins() {
        let config = Config::new()
            .server(Rule::exclude([pattern("a.B/Secret")]))
            .server(Rule::new([pattern("a.B/*")]).payloads(10, 20))
            .server(Rule::all().events(Events::NONE.with(EventKind::Cancel)));
        assert!(config.server_rule("/a.B/Secret").is_none());
        assert_eq!(config.server_rule("/a.B/C").unwrap().max_metadata_bytes, 10);
        let other = config.server_rule("/x.Y/Z").unwrap();
        assert!(other.events.contains(EventKind::Cancel));
        assert!(!other.events.contains(EventKind::ClientHeader));
        assert!(config.client_rule("/a.B/C").is_none(), "no client rules");
    }

    #[test]
    fn events_set() {
        let set: Events = [EventKind::ClientHeader, EventKind::Cancel]
            .into_iter()
            .collect();
        assert!(set.contains(EventKind::ClientHeader));
        assert!(!set.contains(EventKind::ServerHeader));
        assert!(!set.without(EventKind::Cancel).contains(EventKind::Cancel));
        for kind in EventKind::ALL {
            assert!(Events::ALL.contains(kind));
            assert!(!Events::NONE.contains(kind));
            assert_eq!(kind.as_str().parse::<EventKind>().unwrap(), kind);
        }
        assert_eq!(format!("{set:?}"), "{ClientHeader, Cancel}");
    }

    #[test]
    fn json() {
        let config = Config::from_json(
            r#"{
                "client_rpc_events": [
                    {"methods": ["a.B/C", "d.E/*"], "exclude": true},
                    {"methods": ["*"], "max_metadata_bytes": 4096, "max_message_bytes": 128,
                     "events": ["CLIENT_HEADER", "SERVER_TRAILER"]}
                ],
                "project_id": "ignored"
            }"#,
        )
        .unwrap();
        assert!(config.server.is_empty());
        assert_eq!(config.client.len(), 2);
        assert!(config.client_rule("/a.B/C").is_none());
        assert!(config.client_rule("/d.E/F").is_none());
        let rule = config.client_rule("/a.B/D").unwrap();
        assert_eq!(
            (rule.max_metadata_bytes, rule.max_message_bytes),
            (4096, 128)
        );
        assert_eq!(
            rule.events,
            [EventKind::ClientHeader, EventKind::ServerTrailer]
                .into_iter()
                .collect()
        );
        // Defaults: every event, no payload bytes.
        let config = Config::from_json(r#"{"server_rpc_events": [{"methods": ["*"]}]}"#).unwrap();
        assert_eq!(config.server, [Rule::all()]);
        assert_eq!(Config::from_json("{}").unwrap(), Config::new());
    }

    #[test]
    fn bad_json() {
        for (json, want) in [
            ("[", "json"),
            ("[]", "json"),
            (r#"{"client_rpc_events": {}}"#, "json"),
            (r#"{"client_rpc_events": [1]}"#, "json"),
            (r#"{"client_rpc_events": [{"methods": "*"}]}"#, "json"),
            (r#"{"client_rpc_events": [{"methods": [1]}]}"#, "json"),
            (
                r#"{"client_rpc_events": [{"methods": ["*"], "exclude": 1}]}"#,
                "json",
            ),
            (
                r#"{"client_rpc_events": [{"methods": ["*"], "max_message_bytes": -1}]}"#,
                "json",
            ),
            (r#"{"client_rpc_events": [{"methods": ["a.B"]}]}"#, "method"),
            (
                r#"{"server_rpc_events": [{"methods": ["*"], "events": ["NOPE"]}]}"#,
                "event",
            ),
        ] {
            let err = Config::from_json(json).unwrap_err();
            let kind = match err {
                ConfigError::Json(_) => "json",
                ConfigError::Method(_) => "method",
                ConfigError::Event(_) => "event",
            };
            assert_eq!(kind, want, "{json}: {err}");
        }
    }
}

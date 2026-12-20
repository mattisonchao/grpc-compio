//! The xDS bootstrap configuration ([gRFC A27], with authorities from
//! [gRFC A47]).
//!
//! The bootstrap names the management servers, the node identity sent to
//! them, the authorities used by `xdstp://` resource names, and the
//! certificate provider instances that security configuration refers to.
//! It is read from the file named by `GRPC_XDS_BOOTSTRAP`, or else from the
//! JSON in `GRPC_XDS_BOOTSTRAP_CONFIG`.
//!
//! ```
//! use grpc_compio_xds::bootstrap::Bootstrap;
//!
//! let bootstrap = Bootstrap::from_json(r#"{
//!     "xds_servers": [{
//!         "server_uri": "xds.example.com:443",
//!         "channel_creds": [{"type": "insecure"}],
//!         "server_features": ["xds_v3"]
//!     }],
//!     "node": {"id": "client-1"}
//! }"#).unwrap();
//! assert_eq!(bootstrap.servers[0].server_uri, "xds.example.com:443");
//! assert_eq!(bootstrap.listener_resource_name("example.com").unwrap(), "example.com");
//! ```
//!
//! [gRFC A27]: https://github.com/grpc/proposal/blob/master/A27-xds-global-load-balancing.md
//! [gRFC A47]: https://github.com/grpc/proposal/blob/master/A47-xds-federation.md

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use serde_json::{Map, Value};

/// The environment variable that names the bootstrap file.
pub const BOOTSTRAP_FILE_ENV: &str = "GRPC_XDS_BOOTSTRAP";
/// The environment variable that holds the bootstrap JSON itself. Used only
/// when [`BOOTSTRAP_FILE_ENV`] is unset.
pub const BOOTSTRAP_CONFIG_ENV: &str = "GRPC_XDS_BOOTSTRAP_CONFIG";

/// The server feature that keeps listeners and clusters the server stops
/// sending, instead of treating them as deleted ([gRFC A53]). Honored unless
/// `GRPC_EXPERIMENTAL_XDS_DATA_ERROR_HANDLING` is on: then [gRFC A88] keeps
/// them by default, and [`FEATURE_FAIL_ON_DATA_ERRORS`] asks for the opposite.
///
/// [gRFC A53]: https://github.com/grpc/proposal/blob/master/A53-xds-ignore-resource-deletion.md
/// [gRFC A88]: https://github.com/grpc/proposal/blob/master/A88-xds-data-error-handling.md
pub const FEATURE_IGNORE_RESOURCE_DELETION: &str = "ignore_resource_deletion";
/// The server feature that drops a cached resource on a data error (a
/// rejected update, a deletion, or a `NOT_FOUND` or `PERMISSION_DENIED`
/// error from the server), so calls fail rather than keep using it
/// ([gRFC A88]). Without it, data errors keep the cached resource. Read only
/// when `GRPC_EXPERIMENTAL_XDS_DATA_ERROR_HANDLING` is on.
///
/// [gRFC A88]: https://github.com/grpc/proposal/blob/master/A88-xds-data-error-handling.md
pub const FEATURE_FAIL_ON_DATA_ERRORS: &str = "fail_on_data_errors";
/// The server feature saying the server reports missing resources itself
/// (xRFC TP3), so the resource timer only catches a slow server: it waits
/// twice as long and reports `UNAVAILABLE` rather than `NOT_FOUND`
/// ([gRFC A88]). Read only when `GRPC_EXPERIMENTAL_XDS_DATA_ERROR_HANDLING` is
/// on.
///
/// [gRFC A88]: https://github.com/grpc/proposal/blob/master/A88-xds-data-error-handling.md
pub const FEATURE_RESOURCE_TIMER_IS_TRANSIENT_ERROR: &str = "resource_timer_is_transient_error";
/// The server feature that marks a server as trusted ([gRFC A81]).
///
/// [gRFC A81]: https://github.com/grpc/proposal/blob/master/A81-xds-authority-rewriting.md
pub const FEATURE_TRUSTED_XDS_SERVER: &str = "trusted_xds_server";

const DEFAULT_CLIENT_LISTENER_TEMPLATE: &str = "%s";
const XDSTP: &str = "xdstp:";

/// A bootstrap configuration that could not be read or is invalid.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum BootstrapError {
    /// Neither environment variable is set.
    #[error("no xDS bootstrap: set {BOOTSTRAP_FILE_ENV} or {BOOTSTRAP_CONFIG_ENV}")]
    NotConfigured,
    /// The bootstrap file could not be read.
    #[error("reading the xDS bootstrap file {path}: {source}")]
    Read {
        /// The file named by the environment.
        path: String,
        /// Why it could not be read.
        source: std::io::Error,
    },
    /// The bootstrap is not valid JSON.
    #[error("the xDS bootstrap is not valid JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// The bootstrap is JSON but breaks a rule of the format.
    #[error("invalid xDS bootstrap: {0}")]
    Invalid(String),
}

/// A listener resource name that could not be built for a target.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum ResourceNameError {
    /// The target names an authority the bootstrap does not list.
    #[error("xDS authority {0:?} is not in the bootstrap's authorities")]
    UnknownAuthority(String),
}

/// The parsed bootstrap.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Bootstrap {
    /// The default management servers, in order of preference. Never empty.
    pub servers: Vec<ServerConfig>,
    /// The node identity sent to the management servers.
    pub node: Node,
    /// The authorities for `xdstp://` names, by name.
    pub authorities: BTreeMap<String, Authority>,
    /// Certificate provider instances, by instance name.
    pub certificate_providers: BTreeMap<String, CertificateProvider>,
    /// The template for listener names of targets with no authority. `%s`
    /// stands for the target. Defaults to `"%s"`.
    pub client_default_listener_resource_name_template: String,
    /// The template for server-side listener names, if any.
    pub server_listener_resource_name_template: Option<String>,
}

/// Call credentials in the bootstrap ([gRFC A97]).
///
/// [gRFC A97]: https://github.com/grpc/proposal/blob/master/A97-xds-jwt-call-creds.md
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum CallCreds {
    /// `jwt_token_file`: a JWT read from a file, sent as a bearer token.
    JwtTokenFile {
        /// The file.
        path: std::path::PathBuf,
    },
}

/// A credentials entry's `type` and `config`.
type CredsEntry<'a> = (&'a str, Option<&'a Map<String, Value>>);

/// The `type` and optional `config` object of a `channel_creds` or
/// `call_creds` entry.
fn creds_entry<'a>(entry: &'a Value, field: &str) -> Result<CredsEntry<'a>, BootstrapError> {
    let obj = entry
        .as_object()
        .ok_or_else(|| invalid(format!("each {field} entry must be an object")))?;
    let kind = obj
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(format!("a {field} entry has no \"type\" string")))?;
    let config = match obj.get("config") {
        None => None,
        Some(Value::Object(config)) => Some(config),
        Some(_) => return Err(invalid(format!("{field} \"config\" must be an object"))),
    };
    Ok((kind, config))
}

/// The first supported entry of `obj`'s required `channel_creds` list, of
/// `what`. Every entry must be well formed.
fn first_channel_creds(
    obj: &Map<String, Value>,
    what: &str,
) -> Result<ChannelCreds, BootstrapError> {
    let creds = obj
        .get("channel_creds")
        .ok_or_else(|| invalid(format!("{what} has no \"channel_creds\"")))?
        .as_array()
        .ok_or_else(|| invalid("\"channel_creds\" must be an array"))?;
    let mut channel_creds = None;
    for entry in creds {
        if let Some(c) = ChannelCreds::parse(entry)?
            && channel_creds.is_none()
        {
            channel_creds = Some(c);
        }
    }
    channel_creds
        .ok_or_else(|| invalid(format!("{what} lists no supported \"channel_creds\" type")))
}

/// One management server.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub struct ServerConfig {
    /// The server's target, such as `xds.example.com:443`.
    pub server_uri: String,
    /// The credentials used to reach it: the first supported entry of the
    /// bootstrap's `channel_creds`.
    pub channel_creds: ChannelCreds,
    /// The server features the bootstrap lists, such as
    /// [`FEATURE_FAIL_ON_DATA_ERRORS`].
    pub server_features: Vec<String>,
}

impl ServerConfig {
    /// A server at `server_uri`, reached without TLS and with no features.
    pub fn insecure(server_uri: impl Into<String>) -> Self {
        ServerConfig {
            server_uri: server_uri.into(),
            channel_creds: ChannelCreds::Insecure,
            server_features: Vec::new(),
        }
    }

    /// A server at `server_uri`, reached with TLS ([gRFC A65]) and with no
    /// features.
    ///
    /// [gRFC A65]: https://github.com/grpc/proposal/blob/master/A65-xds-mtls-creds-in-bootstrap.md
    pub fn tls(server_uri: impl Into<String>, creds: TlsCreds) -> Self {
        ServerConfig {
            server_uri: server_uri.into(),
            channel_creds: ChannelCreds::Tls(creds),
            server_features: Vec::new(),
        }
    }

    /// Whether the bootstrap lists `feature` for this server.
    pub fn has_feature(&self, feature: &str) -> bool {
        self.server_features.iter().any(|f| f == feature)
    }

    /// Whether listeners and clusters this server stops sending are kept
    /// ([gRFC A53]). Honored unless `GRPC_EXPERIMENTAL_XDS_DATA_ERROR_HANDLING`
    /// is on (gRFC A88).
    ///
    /// [gRFC A53]: https://github.com/grpc/proposal/blob/master/A53-xds-ignore-resource-deletion.md
    pub fn is_resource_deletion_ignored(&self) -> bool {
        self.has_feature(FEATURE_IGNORE_RESOURCE_DELETION)
    }

    /// Whether this server is trusted ([gRFC A81]): its routes may rewrite
    /// calls' authority (`auto_host_rewrite`).
    ///
    /// [gRFC A81]: https://github.com/grpc/proposal/blob/master/A81-xds-authority-rewriting.md
    pub fn is_trusted_xds_server(&self) -> bool {
        self.has_feature(FEATURE_TRUSTED_XDS_SERVER)
    }
}

/// Channel credentials for a management server.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum ChannelCreds {
    /// Plaintext HTTP/2.
    Insecure,
    /// TLS, with mutual TLS when the config has an identity ([gRFC A65]):
    /// `{"type": "tls", "config": {...}}`.
    ///
    /// [gRFC A65]: https://github.com/grpc/proposal/blob/master/A65-xds-mtls-creds-in-bootstrap.md
    Tls(TlsCreds),
}

/// The config of `tls` channel credentials ([gRFC A65]): the files of a
/// `file_watcher` certificate provider, watched for rotations.
///
/// [gRFC A65]: https://github.com/grpc/proposal/blob/master/A65-xds-mtls-creds-in-bootstrap.md
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub struct TlsCreds {
    /// The CA certificates that verify the server (PEM). `None`: the
    /// platform's default roots.
    pub ca_certificate_file: Option<PathBuf>,
    /// The client's certificate chain (PEM), for mutual TLS. Set with
    /// `private_key_file`, or neither.
    pub certificate_file: Option<PathBuf>,
    /// The client's private key (PEM), for mutual TLS.
    pub private_key_file: Option<PathBuf>,
    /// How often the files are read again. Default 10 minutes.
    pub refresh_interval: Duration,
}

impl TlsCreds {
    /// The default time between reads of the files: 10 minutes.
    pub const DEFAULT_REFRESH_INTERVAL: Duration = Duration::from_secs(600);
}

impl Default for TlsCreds {
    /// TLS with the default roots and no client certificate.
    fn default() -> Self {
        TlsCreds {
            ca_certificate_file: None,
            certificate_file: None,
            private_key_file: None,
            refresh_interval: Self::DEFAULT_REFRESH_INTERVAL,
        }
    }
}

impl TlsCreds {
    fn parse(config: Option<&Map<String, Value>>) -> Result<Self, BootstrapError> {
        let mut creds = TlsCreds::default();
        let Some(config) = config else {
            return Ok(creds);
        };
        let file = |key: &str| -> Result<Option<PathBuf>, BootstrapError> {
            match config.get(key) {
                None => Ok(None),
                Some(Value::String(path)) => Ok(Some(PathBuf::from(path))),
                Some(_) => Err(invalid(format!(
                    "tls channel_creds \"{key}\" must be a string"
                ))),
            }
        };
        creds.ca_certificate_file = file("ca_certificate_file")?;
        creds.certificate_file = file("certificate_file")?;
        creds.private_key_file = file("private_key_file")?;
        if creds.certificate_file.is_some() != creds.private_key_file.is_some() {
            return Err(invalid(
                "tls channel_creds need both certificate_file and private_key_file, or neither",
            ));
        }
        if let Some(v) = config.get("refresh_interval") {
            creds.refresh_interval = v
                .as_str()
                .and_then(crate::certs::parse_duration)
                .ok_or_else(|| {
                    invalid(format!("invalid tls channel_creds refresh_interval {v}"))
                })?;
        }
        Ok(creds)
    }
}

impl ChannelCreds {
    fn parse(entry: &Value) -> Result<Option<Self>, BootstrapError> {
        let (kind, config) = creds_entry(entry, "channel_creds")?;
        Ok(match kind {
            "insecure" => Some(ChannelCreds::Insecure),
            "tls" => Some(ChannelCreds::Tls(TlsCreds::parse(config)?)),
            _ => None,
        })
    }
}

/// The node identity ([`envoy.config.core.v3.Node`]).
///
/// [`envoy.config.core.v3.Node`]: https://www.envoyproxy.io/docs/envoy/latest/api-v3/config/core/v3/base.proto
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct Node {
    /// The node's id.
    pub id: String,
    /// The node's cluster.
    pub cluster: String,
    /// Where the node runs.
    pub locality: Option<NodeLocality>,
    /// Opaque metadata for the management server.
    pub metadata: Map<String, Value>,
}

/// Where a node runs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct NodeLocality {
    /// The region.
    pub region: String,
    /// The zone.
    pub zone: String,
    /// The sub-zone.
    pub sub_zone: String,
}

/// An authority for `xdstp://` resource names ([gRFC A47]).
///
/// [gRFC A47]: https://github.com/grpc/proposal/blob/master/A47-xds-federation.md
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Authority {
    /// The template for listener names of targets with this authority.
    /// Starts with `xdstp://<authority>/`.
    pub client_listener_resource_name_template: String,
    /// The authority's own servers. Empty means the bootstrap's default
    /// [`servers`](Bootstrap::servers).
    pub servers: Vec<ServerConfig>,
}

/// A certificate provider instance.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct CertificateProvider {
    /// The plugin, such as `file_watcher`.
    pub plugin_name: String,
    /// The plugin's own configuration.
    pub config: Value,
}

impl Bootstrap {
    /// Reads the bootstrap from the file named by `GRPC_XDS_BOOTSTRAP`, or
    /// else from the JSON in `GRPC_XDS_BOOTSTRAP_CONFIG`.
    pub fn from_env() -> Result<Self, BootstrapError> {
        Self::from_sources(
            std::env::var_os(BOOTSTRAP_FILE_ENV),
            std::env::var(BOOTSTRAP_CONFIG_ENV).ok(),
        )
    }

    /// The file wins over the inline config, as in [`from_env`](Self::from_env).
    fn from_sources(
        file: Option<std::ffi::OsString>,
        config: Option<String>,
    ) -> Result<Self, BootstrapError> {
        if let Some(path) = file {
            // Host configuration, read from the host's disk (outside
            // compio-sim's simulation).
            let text = grpc_compio::rt::on_the_real_disk(|| std::fs::read_to_string(&path))
                .map_err(|source| BootstrapError::Read {
                    path: path.to_string_lossy().into_owned(),
                    source,
                })?;
            return Self::from_json(&text);
        }
        match config {
            Some(text) => Self::from_json(&text),
            None => Err(BootstrapError::NotConfigured),
        }
    }

    /// Parses a bootstrap from its JSON text.
    pub fn from_json(text: &str) -> Result<Self, BootstrapError> {
        let root: Value = serde_json::from_str(text)?;
        let root = root
            .as_object()
            .ok_or_else(|| invalid("the bootstrap must be a JSON object"))?;

        let servers = match root.get("xds_servers") {
            Some(v) => parse_servers(v, "xds_servers")?,
            None => return Err(invalid("\"xds_servers\" is required")),
        };
        if servers.is_empty() {
            return Err(invalid("\"xds_servers\" must not be empty"));
        }

        let node = match root.get("node") {
            Some(v) => parse_node(v)?,
            None => Node::default(),
        };

        let client_default_listener_resource_name_template =
            match root.get("client_default_listener_resource_name_template") {
                Some(v) => string(v, "client_default_listener_resource_name_template")?,
                None => DEFAULT_CLIENT_LISTENER_TEMPLATE.to_owned(),
            };
        let server_listener_resource_name_template = root
            .get("server_listener_resource_name_template")
            .map(|v| string(v, "server_listener_resource_name_template"))
            .transpose()?;

        let mut authorities = BTreeMap::new();
        if let Some(v) = root.get("authorities") {
            let map = v
                .as_object()
                .ok_or_else(|| invalid("\"authorities\" must be an object"))?;
            for (name, auth) in map {
                authorities.insert(name.clone(), parse_authority(name, auth)?);
            }
        }

        let mut certificate_providers = BTreeMap::new();
        if let Some(v) = root.get("certificate_providers") {
            let map = v
                .as_object()
                .ok_or_else(|| invalid("\"certificate_providers\" must be an object"))?;
            for (name, provider) in map {
                let obj = provider.as_object().ok_or_else(|| {
                    invalid(format!("certificate provider {name:?} must be an object"))
                })?;
                let plugin_name = obj
                    .get("plugin_name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        invalid(format!(
                            "certificate provider {name:?} has no \"plugin_name\" string"
                        ))
                    })?
                    .to_owned();
                let config = obj.get("config").cloned().unwrap_or(Value::Null);
                certificate_providers.insert(
                    name.clone(),
                    CertificateProvider {
                        plugin_name,
                        config,
                    },
                );
            }
        }

        Ok(Bootstrap {
            servers,
            node,
            authorities,
            certificate_providers,
            client_default_listener_resource_name_template,
            server_listener_resource_name_template,
        })
    }

    /// The servers that serve resources named under `authority`: the
    /// authority's own servers, or the default servers when it has none or
    /// `authority` is `None` (an old-style name).
    pub fn servers_for(&self, authority: Option<&str>) -> Option<&[ServerConfig]> {
        match authority {
            None => Some(&self.servers),
            Some(name) => {
                let auth = self.authorities.get(name)?;
                Some(if auth.servers.is_empty() {
                    &self.servers
                } else {
                    &auth.servers
                })
            }
        }
    }

    /// The listener resource name for a channel target with no authority,
    /// such as `xds:///example.com`.
    pub fn listener_resource_name(&self, target: &str) -> Result<String, ResourceNameError> {
        Ok(expand_template(
            &self.client_default_listener_resource_name_template,
            target,
        ))
    }

    /// The listener resource name for a channel target with the authority
    /// `authority`, such as `xds://authority/example.com` ([gRFC A47]).
    ///
    /// [gRFC A47]: https://github.com/grpc/proposal/blob/master/A47-xds-federation.md
    pub fn listener_resource_name_for(
        &self,
        authority: &str,
        target: &str,
    ) -> Result<String, ResourceNameError> {
        if authority.is_empty() {
            return self.listener_resource_name(target);
        }
        let auth = self
            .authorities
            .get(authority)
            .ok_or_else(|| ResourceNameError::UnknownAuthority(authority.to_owned()))?;
        Ok(expand_template(
            &auth.client_listener_resource_name_template,
            target,
        ))
    }
}

/// Substitutes `target` for `%s`. In `xdstp:` templates the target is
/// percent-encoded, keeping `/`.
fn expand_template(template: &str, target: &str) -> String {
    if template.starts_with(XDSTP) {
        template.replace("%s", &percent_encode_path(target))
    } else {
        template.replace("%s", target)
    }
}

fn percent_encode_path(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        let keep = b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'-' | b'.'
                    | b'_'
                    | b'~'
                    | b'/'
                    | b'!'
                    | b'$'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b'+'
                    | b','
                    | b';'
                    | b'='
                    | b':'
                    | b'@'
            );
        if keep {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn invalid(msg: impl Into<String>) -> BootstrapError {
    BootstrapError::Invalid(msg.into())
}

fn string(v: &Value, field: &str) -> Result<String, BootstrapError> {
    v.as_str()
        .map(str::to_owned)
        .ok_or_else(|| invalid(format!("{field:?} must be a string")))
}

fn parse_servers(v: &Value, field: &str) -> Result<Vec<ServerConfig>, BootstrapError> {
    let list = v
        .as_array()
        .ok_or_else(|| invalid(format!("{field:?} must be an array")))?;
    list.iter().map(parse_server).collect()
}

fn parse_server(v: &Value) -> Result<ServerConfig, BootstrapError> {
    let obj = v
        .as_object()
        .ok_or_else(|| invalid("each xDS server must be an object"))?;
    let server_uri = match obj.get("server_uri") {
        Some(v) => string(v, "server_uri")?,
        None => return Err(invalid("an xDS server has no \"server_uri\"")),
    };
    if server_uri.is_empty() {
        return Err(invalid("an xDS server has an empty \"server_uri\""));
    }
    let channel_creds = first_channel_creds(obj, &format!("xDS server {server_uri:?}"))?;
    let mut server_features = Vec::new();
    if let Some(v) = obj.get("server_features") {
        let list = v
            .as_array()
            .ok_or_else(|| invalid("\"server_features\" must be an array"))?;
        for f in list {
            // Unknown entries are allowed; non-strings are ignored.
            if let Some(s) = f.as_str() {
                server_features.push(s.to_owned());
            }
        }
    }
    Ok(ServerConfig {
        server_uri,
        channel_creds,
        server_features,
    })
}

fn parse_node(v: &Value) -> Result<Node, BootstrapError> {
    let obj = v
        .as_object()
        .ok_or_else(|| invalid("\"node\" must be an object"))?;
    let opt_string = |field: &str| -> Result<String, BootstrapError> {
        obj.get(field)
            .map(|v| string(v, field))
            .transpose()
            .map(Option::unwrap_or_default)
    };
    let id = opt_string("id")?;
    let cluster = opt_string("cluster")?;
    let locality = match obj.get("locality") {
        None => None,
        Some(v) => {
            let l = v
                .as_object()
                .ok_or_else(|| invalid("\"node.locality\" must be an object"))?;
            let field = |name: &str| -> Result<String, BootstrapError> {
                l.get(name)
                    .map(|v| string(v, name))
                    .transpose()
                    .map(Option::unwrap_or_default)
            };
            Some(NodeLocality {
                region: field("region")?,
                zone: field("zone")?,
                sub_zone: field("sub_zone")?,
            })
        }
    };
    let metadata = match obj.get("metadata") {
        None => Map::new(),
        Some(Value::Object(m)) => m.clone(),
        Some(_) => return Err(invalid("\"node.metadata\" must be an object")),
    };
    Ok(Node {
        id,
        cluster,
        locality,
        metadata,
    })
}

fn parse_authority(name: &str, v: &Value) -> Result<Authority, BootstrapError> {
    let obj = v
        .as_object()
        .ok_or_else(|| invalid(format!("authority {name:?} must be an object")))?;
    let prefix = format!("xdstp://{name}/");
    let client_listener_resource_name_template = match obj
        .get("client_listener_resource_name_template")
    {
        Some(v) => {
            let t = string(v, "client_listener_resource_name_template")?;
            if !t.starts_with(&prefix) {
                return Err(invalid(format!(
                    "authority {name:?}: \"client_listener_resource_name_template\" must start with {prefix:?}"
                )));
            }
            t
        }
        None => format!("{prefix}envoy.config.listener.v3.Listener/%s"),
    };
    let servers = match obj.get("xds_servers") {
        Some(v) => parse_servers(v, "xds_servers")?,
        None => Vec::new(),
    };
    Ok(Authority {
        client_listener_resource_name_template,
        servers,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINIMAL: &str = r#"{
        "xds_servers": [{"server_uri": "xds:443", "channel_creds": [{"type": "insecure"}]}]
    }"#;

    fn err(text: &str) -> String {
        Bootstrap::from_json(text).unwrap_err().to_string()
    }

    #[test]
    fn minimal_bootstrap_has_defaults() {
        let b = Bootstrap::from_json(MINIMAL).unwrap();
        assert_eq!(b.servers, vec![ServerConfig::insecure("xds:443")]);
        assert_eq!(b.node, Node::default());
        assert!(b.authorities.is_empty());
        assert!(b.certificate_providers.is_empty());
        assert_eq!(b.client_default_listener_resource_name_template, "%s");
        assert_eq!(b.server_listener_resource_name_template, None);
        assert_eq!(b.listener_resource_name("svc").unwrap(), "svc");
    }

    #[test]
    fn full_bootstrap() {
        let b = Bootstrap::from_json(
            r#"{
            "xds_servers": [
                {"server_uri": "a:1",
                 "channel_creds": [{"type": "google_default"}, {"type": "insecure", "config": {}}],
                 "server_features": ["xds_v3", "ignore_resource_deletion", 7]},
                {"server_uri": "b:2", "channel_creds": [{"type": "insecure"}],
                 "server_features": ["trusted_xds_server"]}
            ],
            "node": {
                "id": "n1", "cluster": "c1",
                "locality": {"region": "r", "zone": "z", "sub_zone": "s"},
                "metadata": {"k": ["v", 1]},
                "user_agent_name": "ignored"
            },
            "authorities": {
                "auth.example": {
                    "client_listener_resource_name_template": "xdstp://auth.example/envoy.config.listener.v3.Listener/team/%s",
                    "xds_servers": [{"server_uri": "c:3", "channel_creds": [{"type": "insecure"}]}]
                },
                "empty": {}
            },
            "certificate_providers": {
                "default": {"plugin_name": "file_watcher", "config": {"certificate_file": "/c"}}
            },
            "client_default_listener_resource_name_template": "xdstp://auth.example/envoy.config.listener.v3.Listener/%s",
            "server_listener_resource_name_template": "grpc/server?xds.resource.listening_address=%s"
        }"#,
        )
        .unwrap();
        assert_eq!(b.servers.len(), 2);
        assert_eq!(b.servers[0].channel_creds, ChannelCreds::Insecure);
        assert!(b.servers[0].has_feature("ignore_resource_deletion"));
        assert!(b.servers[0].is_resource_deletion_ignored());
        assert!(b.servers[0].has_feature("xds_v3"));
        assert!(!b.servers[1].has_feature("ignore_resource_deletion"));
        assert!(!b.servers[0].is_trusted_xds_server());
        assert!(b.servers[1].is_trusted_xds_server());
        assert_eq!(b.node.id, "n1");
        assert_eq!(b.node.cluster, "c1");
        assert_eq!(
            b.node.locality,
            Some(NodeLocality {
                region: "r".into(),
                zone: "z".into(),
                sub_zone: "s".into()
            })
        );
        assert_eq!(b.node.metadata["k"], serde_json::json!(["v", 1]));
        assert_eq!(
            b.certificate_providers["default"].plugin_name,
            "file_watcher"
        );
        assert_eq!(
            b.certificate_providers["default"].config["certificate_file"],
            "/c"
        );
        assert_eq!(
            b.authorities["empty"].client_listener_resource_name_template,
            "xdstp://empty/envoy.config.listener.v3.Listener/%s"
        );
        assert_eq!(
            b.servers_for(Some("auth.example")).unwrap()[0].server_uri,
            "c:3"
        );
        assert_eq!(b.servers_for(Some("empty")).unwrap()[0].server_uri, "a:1");
        assert_eq!(b.servers_for(None).unwrap()[0].server_uri, "a:1");
        assert!(b.servers_for(Some("nope")).is_none());
        assert_eq!(
            b.server_listener_resource_name_template.as_deref(),
            Some("grpc/server?xds.resource.listening_address=%s")
        );

        // A47 names: xdstp templates percent-encode the target, keeping '/'.
        assert_eq!(
            b.listener_resource_name("svc/a b?c").unwrap(),
            "xdstp://auth.example/envoy.config.listener.v3.Listener/svc/a%20b%3Fc"
        );
        assert_eq!(
            b.listener_resource_name_for("auth.example", "svc").unwrap(),
            "xdstp://auth.example/envoy.config.listener.v3.Listener/team/svc"
        );
        assert_eq!(
            b.listener_resource_name_for("", "svc").unwrap(),
            "xdstp://auth.example/envoy.config.listener.v3.Listener/svc"
        );
        assert_eq!(
            b.listener_resource_name_for("unknown", "svc").unwrap_err(),
            ResourceNameError::UnknownAuthority("unknown".into())
        );
    }

    #[test]
    fn old_style_template_does_not_encode() {
        let b = Bootstrap::from_json(
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}],
                "client_default_listener_resource_name_template": "prefix/%s"}"#,
        )
        .unwrap();
        assert_eq!(b.listener_resource_name("a b").unwrap(), "prefix/a b");
    }

    #[test]
    fn invalid_bootstraps() {
        let cases: &[(&str, &str)] = &[
            ("not json", "not valid JSON"),
            ("[]", "must be a JSON object"),
            ("{}", "\"xds_servers\" is required"),
            (r#"{"xds_servers": []}"#, "must not be empty"),
            (r#"{"xds_servers": {}}"#, "must be an array"),
            (r#"{"xds_servers": [1]}"#, "must be an object"),
            (
                r#"{"xds_servers": [{"channel_creds": [{"type": "insecure"}]}]}"#,
                "no \"server_uri\"",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "", "channel_creds": [{"type": "insecure"}]}]}"#,
                "empty \"server_uri\"",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x"}]}"#,
                "no \"channel_creds\"",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "google_default"}]}]}"#,
                "no supported \"channel_creds\"",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"config": {}}]}]}"#,
                "no \"type\" string",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure", "config": 1}]}]}"#,
                "\"config\" must be an object",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}], "server_features": "a"}]}"#,
                "\"server_features\" must be an array",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "node": 1}"#,
                "\"node\" must be an object",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "node": {"id": 1}}"#,
                "\"id\" must be a string",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "node": {"metadata": []}}"#,
                "\"node.metadata\" must be an object",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "authorities": {"a": {"client_listener_resource_name_template": "xdstp://b/%s"}}}"#,
                "must start with \"xdstp://a/\"",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "certificate_providers": {"p": {}}}"#,
                "no \"plugin_name\"",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": {}}]}"#,
                "\"channel_creds\" must be an array",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [1]}]}"#,
                "each channel_creds entry must be an object",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "server_listener_resource_name_template": 1}"#,
                "\"server_listener_resource_name_template\" must be a string",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "authorities": []}"#,
                "\"authorities\" must be an object",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "authorities": {"a": 1}}"#,
                "authority \"a\" must be an object",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "certificate_providers": []}"#,
                "\"certificate_providers\" must be an object",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "certificate_providers": {"p": 1}}"#,
                "certificate provider \"p\" must be an object",
            ),
            (
                r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "node": {"locality": 1}}"#,
                "\"node.locality\" must be an object",
            ),
        ];
        for (text, want) in cases {
            let got = err(text);
            assert!(got.contains(want), "{text}: got {got:?}, want {want:?}");
        }
    }

    #[test]
    fn file_wins_over_inline_config() {
        let path = std::env::temp_dir().join(format!("gc-xds-bootstrap-{}", std::process::id()));
        grpc_compio::rt::on_the_real_disk(|| std::fs::write(&path, MINIMAL)).unwrap();
        let b = Bootstrap::from_sources(Some(path.clone().into()), Some("garbage".into())).unwrap();
        assert_eq!(b.servers[0].server_uri, "xds:443");
        grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&path)).unwrap();

        let b = Bootstrap::from_sources(None, Some(MINIMAL.into())).unwrap();
        assert_eq!(b.servers.len(), 1);
        assert!(matches!(
            Bootstrap::from_sources(None, None),
            Err(BootstrapError::NotConfigured)
        ));
        assert!(matches!(
            Bootstrap::from_sources(Some(path.into()), None),
            Err(BootstrapError::Read { .. })
        ));
    }

    /// `from_env` reads the same two variables `from_sources` takes.
    #[test]
    fn from_env_reads_the_bootstrap_variables() {
        let want = Bootstrap::from_sources(
            std::env::var_os(BOOTSTRAP_FILE_ENV),
            std::env::var(BOOTSTRAP_CONFIG_ENV).ok(),
        );
        assert_eq!(format!("{:?}", Bootstrap::from_env()), format!("{want:?}"));
    }

    fn server_with(creds: &str) -> Result<ServerConfig, BootstrapError> {
        Bootstrap::from_json(&format!(
            r#"{{"xds_servers": [{{"server_uri": "xds:443", "channel_creds": {creds}}}],
                "node": {{"id": "n"}}}}"#
        ))
        .map(|b| b.servers[0].clone())
    }

    #[test]
    fn tls_channel_creds() {
        // No config: default roots, no identity.
        let s = server_with(r#"[{"type": "tls"}]"#).unwrap();
        assert_eq!(s, ServerConfig::tls("xds:443", TlsCreds::default()));
        assert_eq!(
            TlsCreds::default().refresh_interval,
            Duration::from_secs(600)
        );
        let s = server_with(
            r#"[{"type": "tls", "config": {"ca_certificate_file": "/ca.pem",
                "certificate_file": "/c.pem", "private_key_file": "/k.pem",
                "refresh_interval": "30s"}}]"#,
        )
        .unwrap();
        let ChannelCreds::Tls(creds) = s.channel_creds else {
            panic!("{s:?}");
        };
        assert_eq!(creds.ca_certificate_file, Some(PathBuf::from("/ca.pem")));
        assert_eq!(creds.certificate_file, Some(PathBuf::from("/c.pem")));
        assert_eq!(creds.private_key_file, Some(PathBuf::from("/k.pem")));
        assert_eq!(creds.refresh_interval, Duration::from_secs(30));
        // The first supported entry wins: tls now, where insecure used to.
        let s =
            server_with(r#"[{"type": "google_default"}, {"type": "tls"}, {"type": "insecure"}]"#)
                .unwrap();
        assert!(matches!(s.channel_creds, ChannelCreds::Tls(_)));
    }

    #[test]
    fn invalid_tls_channel_creds() {
        for (creds, want) in [
            (
                r#"[{"type": "tls", "config": {"certificate_file": "/c.pem"}}]"#,
                "both certificate_file and private_key_file",
            ),
            (
                r#"[{"type": "tls", "config": {"private_key_file": "/k.pem"}}]"#,
                "both certificate_file and private_key_file",
            ),
            (
                r#"[{"type": "tls", "config": {"ca_certificate_file": 1}}]"#,
                "\"ca_certificate_file\" must be a string",
            ),
            (
                r#"[{"type": "tls", "config": {"refresh_interval": "soon"}}]"#,
                "invalid tls channel_creds refresh_interval",
            ),
            (r#"[{"type": "tls", "config": []}]"#, "must be an object"),
        ] {
            let err = server_with(creds).unwrap_err().to_string();
            assert!(err.contains(want), "{creds}: {err}");
        }
    }
}

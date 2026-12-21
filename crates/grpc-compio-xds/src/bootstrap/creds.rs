use super::*;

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
pub(super) type CredsEntry<'a> = (&'a str, Option<&'a Map<String, Value>>);

/// The `type` and optional `config` object of a `channel_creds` or
/// `call_creds` entry.
pub(super) fn creds_entry<'a>(
    entry: &'a Value,
    field: &str,
) -> Result<CredsEntry<'a>, BootstrapError> {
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
pub(super) fn first_channel_creds(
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
    pub(super) fn parse(config: Option<&Map<String, Value>>) -> Result<Self, BootstrapError> {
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
    pub(super) fn parse(entry: &Value) -> Result<Option<Self>, BootstrapError> {
        let (kind, config) = creds_entry(entry, "channel_creds")?;
        Ok(match kind {
            "insecure" => Some(ChannelCreds::Insecure),
            "tls" => Some(ChannelCreds::Tls(TlsCreds::parse(config)?)),
            _ => None,
        })
    }
}

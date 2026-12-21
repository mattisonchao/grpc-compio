use super::*;

pub(super) fn invalid(msg: impl Into<String>) -> BootstrapError {
    BootstrapError::Invalid(msg.into())
}

pub(super) fn string(v: &Value, field: &str) -> Result<String, BootstrapError> {
    v.as_str()
        .map(str::to_owned)
        .ok_or_else(|| invalid(format!("{field:?} must be a string")))
}

pub(super) fn parse_servers(v: &Value, field: &str) -> Result<Vec<ServerConfig>, BootstrapError> {
    let list = v
        .as_array()
        .ok_or_else(|| invalid(format!("{field:?} must be an array")))?;
    list.iter().map(parse_server).collect()
}

pub(super) fn parse_server(v: &Value) -> Result<ServerConfig, BootstrapError> {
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

pub(super) fn parse_node(v: &Value) -> Result<Node, BootstrapError> {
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

pub(super) fn parse_authority(name: &str, v: &Value) -> Result<Authority, BootstrapError> {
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

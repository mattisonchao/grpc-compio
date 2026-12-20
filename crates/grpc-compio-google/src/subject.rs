//! The subject token of external account credentials: from a file, a URL
//! or AWS, as gRPC C++'s file, url and aws credential sources.

use std::ffi::OsString;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use http::Uri;
use serde_json::{Map, Value, json};

use crate::error::CredentialsError;
use crate::external::{Config, cpp_url_encode, invalid_json, parse_uri, send};
use crate::http::{HttpClient, Request};
use crate::sigv4::{self, AwsKeys};
use crate::token::{optional_str, read_file, required_str};

/// The AWS credential source version C++ accepts.
const AWS_ENVIRONMENT_ID: &str = "aws1";

pub(crate) enum Source {
    File {
        path: PathBuf,
        format: Format,
    },
    Url {
        uri: Uri,
        headers: Vec<(String, String)>,
        format: Format,
    },
    Aws(Aws),
}

impl Source {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Source::File { .. } => "file",
            Source::Url { .. } => "url",
            Source::Aws(_) => "aws",
        }
    }
}

/// How a file or URL holds the subject token.
pub(crate) enum Format {
    Text,
    Json(String),
}

pub(crate) struct Aws {
    region_url: String,
    url: Option<String>,
    regional_cred_verification_url: String,
    imdsv2_session_token_url: Option<String>,
}

pub(crate) fn parse_source(source: &Map<String, Value>) -> Result<Source, CredentialsError> {
    if source.contains_key("environment_id") {
        let id = required_str(source, "environment_id")?;
        if id != AWS_ENVIRONMENT_ID {
            return Err(CredentialsError::UnsupportedType(id));
        }
        return Ok(Source::Aws(Aws {
            region_url: required_str(source, "region_url")?,
            url: optional_str(source, "url")?,
            regional_cred_verification_url: required_str(source, "regional_cred_verification_url")?,
            imdsv2_session_token_url: optional_str(source, "imdsv2_session_token_url")?,
        }));
    }
    if source.contains_key("file") {
        return Ok(Source::File {
            path: PathBuf::from(required_str(source, "file")?),
            format: parse_format(source)?,
        });
    }
    if source.contains_key("url") {
        let url = required_str(source, "url")?;
        let uri = url
            .parse()
            .map_err(|e| CredentialsError::InvalidUri(format!("{url:?}: {e}")))?;
        let headers = match source.get("headers") {
            None => Vec::new(),
            Some(Value::Object(headers)) => headers
                .iter()
                .map(|(k, v)| match v {
                    Value::String(v) => Ok((k.clone(), v.clone())),
                    _ => Err(invalid_json(format!("header {k} is not a string"))),
                })
                .collect::<Result<_, _>>()?,
            Some(_) => return Err(invalid_json("credential_source.headers is not an object")),
        };
        return Ok(Source::Url {
            uri,
            headers,
            format: parse_format(source)?,
        });
    }
    Err(invalid_json(
        "credential_source has no file, url or environment_id",
    ))
}

fn parse_format(source: &Map<String, Value>) -> Result<Format, CredentialsError> {
    let format = match source.get("format") {
        None => return Ok(Format::Text),
        Some(Value::Object(format)) => format,
        Some(_) => return Err(invalid_json("credential_source.format is not an object")),
    };
    match required_str(format, "type")?.as_str() {
        "json" => Ok(Format::Json(required_str(
            format,
            "subject_token_field_name",
        )?)),
        // C++ treats any other type as text.
        _ => Ok(Format::Text),
    }
}

/// The subject token from the configured source.
pub(crate) async fn subject_token(
    config: &Config,
    client: &HttpClient,
    env: &(dyn Fn(&str) -> Option<OsString> + Send + Sync),
) -> Result<String, String> {
    match &config.source {
        Source::File { path, format } => {
            let bytes = read_file(path).map_err(|e| e.to_string())?;
            let text =
                String::from_utf8(bytes).map_err(|_| format!("{} is not UTF-8", path.display()))?;
            from_format(format, text)
        }
        Source::Url {
            uri,
            headers,
            format,
        } => {
            let mut request = Request::get(uri.clone());
            for (name, value) in headers {
                request.headers.push((name.clone(), value.clone()));
            }
            let response = send(client, "subject token URL", request).await?;
            let text = String::from_utf8(response.body)
                .map_err(|_| "the subject token is not UTF-8".to_owned())?;
            from_format(format, text)
        }
        Source::Aws(aws) => aws_subject_token(config, aws, client, env, SystemTime::now()).await,
    }
}

fn from_format(format: &Format, text: String) -> Result<String, String> {
    match format {
        Format::Text => Ok(text),
        Format::Json(field) => {
            let json: Value = serde_json::from_str(&text)
                .ok()
                .filter(Value::is_object)
                .ok_or("the subject token source is not a JSON object")?;
            json.get(field)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| {
                    format!("the subject token field {field:?} is missing or not a string")
                })
        }
    }
}

const AWS_REGION: &str = "AWS_REGION";
const AWS_DEFAULT_REGION: &str = "AWS_DEFAULT_REGION";
const AWS_ACCESS_KEY_ID: &str = "AWS_ACCESS_KEY_ID";
const AWS_SECRET_ACCESS_KEY: &str = "AWS_SECRET_ACCESS_KEY";
const AWS_SESSION_TOKEN: &str = "AWS_SESSION_TOKEN";

fn env_string(
    env: &(dyn Fn(&str) -> Option<OsString> + Send + Sync),
    name: &str,
) -> Option<String> {
    env(name).and_then(|v| v.into_string().ok())
}

/// The AWS subject token, as gRPC C++ builds it: a signed
/// `GetCallerIdentity` request, serialized and URL-encoded.
async fn aws_subject_token(
    config: &Config,
    aws: &Aws,
    client: &HttpClient,
    env: &(dyn Fn(&str) -> Option<OsString> + Send + Sync),
    now: SystemTime,
) -> Result<String, String> {
    let region_env = env_string(env, AWS_REGION).or_else(|| env_string(env, AWS_DEFAULT_REGION));
    let key_env = env_string(env, AWS_ACCESS_KEY_ID).zip(env_string(env, AWS_SECRET_ACCESS_KEY));
    let use_metadata = !(region_env.is_some() && key_env.is_some());
    let session = match &aws.imdsv2_session_token_url {
        Some(url) if use_metadata => {
            let request = Request {
                method: "PUT",
                uri: parse_uri("imdsv2_session_token_url", url)?,
                headers: vec![(
                    "x-aws-ec2-metadata-token-ttl-seconds".to_owned(),
                    "300".to_owned(),
                )],
                body: Vec::new(),
            };
            let response = send(client, "AWS session token", request).await?;
            Some(String::from_utf8_lossy(&response.body).into_owned())
        }
        _ => None,
    };
    let metadata_get = |what: &'static str, url: String| {
        let session = session.clone();
        async move {
            let mut request = Request::get(parse_uri(what, &url)?);
            if let Some(session) = session {
                request = request.header("x-aws-ec2-metadata-token", session);
            }
            let response = send(client, what, request).await?;
            String::from_utf8(response.body).map_err(|_| format!("the AWS {what} is not UTF-8"))
        }
    };
    let region = match region_env {
        Some(region) => region,
        None => {
            // The metadata server answers with the zone; C++ drops its last
            // character to get the region.
            let mut zone = metadata_get("region_url", aws.region_url.clone()).await?;
            zone.pop();
            zone
        }
    };
    let keys = match key_env {
        Some((access_key_id, secret_access_key)) => AwsKeys {
            access_key_id,
            secret_access_key,
            token: env_string(env, AWS_SESSION_TOKEN),
        },
        None => {
            let url = aws
                .url
                .clone()
                .ok_or("missing role name when retrieving signing keys")?;
            let role = metadata_get("url", url.clone()).await?;
            let keys = metadata_get("url", format!("{url}/{role}")).await?;
            let keys: Value = serde_json::from_str(&keys)
                .ok()
                .filter(Value::is_object)
                .ok_or("invalid AWS signing keys response")?;
            let field = |name: &str| {
                keys.get(name)
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .ok_or_else(|| format!("missing or invalid {name} in the AWS signing keys"))
            };
            AwsKeys {
                access_key_id: field("AccessKeyId")?,
                secret_access_key: field("SecretAccessKey")?,
                token: Some(field("Token")?),
            }
        }
    };
    let url = aws
        .regional_cred_verification_url
        .replace("{region}", &region);
    let uri = parse_uri("regional_cred_verification_url", &url)?;
    let secs = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    let signed = sigv4::sign(
        &keys,
        "POST",
        &uri,
        &region,
        "",
        &[],
        &sigv4::amz_date(secs),
    );
    let header = |name: &str| signed.get(name).cloned().unwrap_or_default();
    let token = json!({
        "url": url,
        "method": "POST",
        "headers": [
            {"key": "Authorization", "value": header("Authorization")},
            {"key": "host", "value": header("host")},
            {"key": "x-amz-date", "value": header("x-amz-date")},
            {"key": "x-amz-security-token", "value": header("x-amz-security-token")},
            {"key": "x-goog-cloud-target-resource", "value": config.audience},
        ],
    });
    Ok(cpp_url_encode(&token.to_string()))
}

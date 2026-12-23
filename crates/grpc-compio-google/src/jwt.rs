//! Service account JWT access credentials.

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use grpc_compio::Status;
use grpc_compio::credentials::{CallCredentials, CredentialsRequest};
use grpc_compio::metadata::{AsciiMetadataValue, MetadataMap};
use grpc_compio::rt;
use ring::rand::SystemRandom;
use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};
use rustls_pki_types::PrivatePkcs8KeyDer;
use rustls_pki_types::pem::PemObject;
use serde_json::json;

use crate::cache::REFRESH_BEFORE;
use crate::error::CredentialsError;
use crate::http::HttpClient;
use crate::rab::{IAM_CREDENTIALS, Rab, service_account_url};
use crate::token::{check_type, json_object, process_env, required_str};

/// The longest a token may live, as gRPC C++'s
/// `grpc_max_auth_token_lifetime`.
const MAX_LIFETIME: Duration = Duration::from_secs(3600);
/// How many service URLs' tokens are kept.
const CACHE_SIZE: usize = 16;

/// A service account's key, signing a JWT for each service it calls, with no
/// token endpoint: gRPC C++'s `ServiceAccountJWTAccessCredentials`.
///
/// The JWT's audience is the call's service URL
/// (`https://<host>/<package.Service>`); it is signed with RS256, sent as
/// `authorization: Bearer <jwt>`, and reused until a minute before it
/// expires. `Debug` hides the key.
///
/// ```no_run
/// use grpc_compio::client::Endpoint;
/// use grpc_compio_google::ServiceAccountJwtAccessCredentials;
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let key = std::fs::read("service-account.json")?;
/// let endpoint = Endpoint::from_static("https://pubsub.googleapis.com")
///     .call_credentials(ServiceAccountJwtAccessCredentials::from_json(key)?);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct ServiceAccountJwtAccessCredentials {
    inner: Arc<Inner>,
    lifetime: Duration,
    rab: Option<Rab>,
}

struct Inner {
    client_email: String,
    private_key_id: String,
    key: RsaKeyPair,
    /// Tokens by service URL, oldest first.
    cache: Mutex<Vec<(String, AsciiMetadataValue, std::time::Instant)>>,
}

impl fmt::Debug for ServiceAccountJwtAccessCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServiceAccountJwtAccessCredentials")
            .field("client_email", &self.inner.client_email)
            .field("private_key_id", &self.inner.private_key_id)
            .field("lifetime", &self.lifetime)
            .finish_non_exhaustive()
    }
}

impl ServiceAccountJwtAccessCredentials {
    /// Credentials from a service account key file's contents
    /// (`"type": "service_account"`): its `client_email`, `private_key_id`
    /// and PKCS#8 `private_key`.
    ///
    /// # Errors
    ///
    /// [`CredentialsError::InvalidJson`], [`CredentialsError::MissingField`],
    /// [`CredentialsError::UnsupportedType`] if `type` isn't
    /// `service_account`, or [`CredentialsError::InvalidKey`].
    pub fn from_json(key: impl AsRef<[u8]>) -> Result<Self, CredentialsError> {
        let map = json_object(key.as_ref())?;
        check_type(&map, "service_account")?;
        let client_email = required_str(&map, "client_email")?;
        let private_key_id = required_str(&map, "private_key_id")?;
        let pem = required_str(&map, "private_key")?;
        let der = PrivatePkcs8KeyDer::from_pem_slice(pem.as_bytes())
            .map_err(|e| CredentialsError::InvalidKey(format!("not a PKCS#8 PEM key: {e}")))?;
        let key = RsaKeyPair::from_pkcs8(der.secret_pkcs8_der())
            .map_err(|e| CredentialsError::InvalidKey(e.to_string()))?;
        let rab = Rab::create(
            &service_account_url(IAM_CREDENTIALS, &client_email),
            &process_env,
            HttpClient::default(),
        );
        Ok(ServiceAccountJwtAccessCredentials {
            inner: Arc::new(Inner {
                client_email,
                private_key_id,
                key,
                cache: Mutex::default(),
            }),
            lifetime: MAX_LIFETIME,
            rab,
        })
    }

    /// How long each JWT is valid. Default and most one hour, as in gRPC
    /// C++; a longer one is cut to an hour.
    pub fn token_lifetime(mut self, lifetime: Duration) -> Self {
        self.lifetime = lifetime.min(MAX_LIFETIME);
        self
    }

    /// The token for `service_url`: cached, or newly signed.
    pub(crate) fn token(&self, service_url: &str) -> Result<AsciiMetadataValue, Status> {
        let now = rt::now();
        let mut cache = self.inner.cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.retain(|(_, _, expires_at)| *expires_at > now + REFRESH_BEFORE);
        if let Some((_, value, _)) = cache.iter().find(|(url, _, _)| url == service_url) {
            return Ok(value.clone());
        }
        let jwt = self.sign(service_url, SystemTime::now())?;
        let mut value: AsciiMetadataValue = format!("Bearer {jwt}")
            .parse()
            .map_err(|_| Status::unavailable("the JWT isn't a valid header value"))?; // coverage: unreachable (a JWT is base64url and dots, always a header value)
        value.set_sensitive(true);
        if cache.len() >= CACHE_SIZE {
            cache.remove(0);
        }
        cache.push((service_url.to_owned(), value.clone(), now + self.lifetime));
        Ok(value)
    }

    /// The same credentials with `rab` as their regional access boundary.
    #[cfg(test)]
    pub(crate) fn rab(mut self, rab: Option<Rab>) -> Self {
        self.rab = rab;
        self
    }

    #[cfg(test)]
    pub(crate) fn inner_cache_len(&self) -> usize {
        self.inner.cache.lock().unwrap().len()
    }

    /// A JWT for `audience`, issued at `now`.
    pub(crate) fn sign(&self, audience: &str, now: SystemTime) -> Result<String, Status> {
        let iat = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        let header = json!({
            "alg": "RS256",
            "typ": "JWT",
            "kid": self.inner.private_key_id,
        });
        let claims = json!({
            "iss": self.inner.client_email,
            "sub": self.inner.client_email,
            "aud": audience,
            "iat": iat,
            "exp": iat + self.lifetime.as_secs(),
        });
        let signing_input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        );
        let mut signature = vec![0; self.inner.key.public().modulus_len()];
        self.inner
            .key
            .sign(
                &RSA_PKCS1_SHA256,
                &SystemRandom::new(),
                signing_input.as_bytes(),
                &mut signature,
            )
            .map_err(|_| Status::unavailable("signing the JWT failed"))?; // coverage: unreachable (RSA signing with a parsed key fails only internally)
        Ok(format!(
            "{signing_input}.{}",
            URL_SAFE_NO_PAD.encode(signature)
        ))
    }

    pub(crate) fn header(&self, service_url: &str) -> Result<MetadataMap, Status> {
        let mut metadata = MetadataMap::new();
        let token = self.token(service_url)?;
        if let Some(rab) = &self.rab {
            rab.apply(&token, service_url, &mut metadata);
        }
        metadata.insert("authorization", token);
        Ok(metadata)
    }
}

impl CallCredentials for ServiceAccountJwtAccessCredentials {
    async fn metadata(&self, info: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
        self.header(info.service_url())
    }
}

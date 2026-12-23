//! Google IAM credentials.

use std::fmt;

use grpc_compio::Status;
use grpc_compio::credentials::{CallCredentials, CredentialsRequest};
use grpc_compio::metadata::{AsciiMetadataValue, MetadataMap};

use crate::error::CredentialsError;

/// An IAM authorization token and authority selector, sent as the
/// `x-goog-iam-authorization-token` and `x-goog-iam-authority-selector`
/// headers: gRPC C++'s `GoogleIAMCredentials`.
///
/// Sent only over a secure connection. `Debug` hides the token.
#[derive(Clone)]
pub struct IamCredentials {
    token: AsciiMetadataValue,
    authority_selector: AsciiMetadataValue,
}

impl fmt::Debug for IamCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IamCredentials")
            .field("authority_selector", &self.authority_selector)
            .finish_non_exhaustive()
    }
}

impl IamCredentials {
    /// Credentials sending `authorization_token` and `authority_selector`.
    ///
    /// # Errors
    ///
    /// [`CredentialsError::InvalidMetadata`] if either isn't a valid
    /// metadata value.
    pub fn new(
        authorization_token: impl AsRef<str>,
        authority_selector: impl AsRef<str>,
    ) -> Result<Self, CredentialsError> {
        let mut token: AsciiMetadataValue = authorization_token
            .as_ref()
            .parse()
            .map_err(|_| CredentialsError::InvalidMetadata("x-goog-iam-authorization-token"))?;
        token.set_sensitive(true);
        let authority_selector = authority_selector
            .as_ref()
            .parse()
            .map_err(|_| CredentialsError::InvalidMetadata("x-goog-iam-authority-selector"))?;
        Ok(IamCredentials {
            token,
            authority_selector,
        })
    }

    pub(crate) fn header(&self) -> MetadataMap {
        let mut metadata = MetadataMap::new();
        metadata.insert("x-goog-iam-authorization-token", self.token.clone());
        metadata.insert(
            "x-goog-iam-authority-selector",
            self.authority_selector.clone(),
        );
        metadata
    }
}

impl CallCredentials for IamCredentials {
    async fn metadata(&self, _info: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
        Ok(self.header())
    }
}

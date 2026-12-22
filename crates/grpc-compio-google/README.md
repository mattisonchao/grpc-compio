# grpc-compio-google

Google credentials for [grpc-compio](https://github.com/mattisonchao/grpc-compio) clients: the call credentials gRPC C++ has for Google APIs.

- `DefaultCredentials`: application default credentials (`GOOGLE_APPLICATION_CREDENTIALS`, gcloud's file, then the GCE metadata server), and `channel_credentials()` for TLS with them.
- `ComputeEngineCredentials`: the VM's service account access token.
- `ServiceAccountJwtAccessCredentials`: a self-signed JWT per service, from a service account key.
- `RefreshTokenCredentials`: an `authorized_user` refresh token.
- `StsCredentials`: OAuth 2.0 token exchange (RFC 8693).
- `ExternalAccountCredentials`: workload and workforce identity federation (`external_account`): a token file or URL, or AWS, exchanged for Google access tokens.
- `IdentityTokenCredentials`: the VM's identity token for an audience (gRFC A83).
- `IamCredentials`: IAM authorization token and authority selector headers.

```rust,no_run
use grpc_compio::client::Endpoint;
use grpc_compio_google::DefaultCredentials;

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let credentials = DefaultCredentials::new().await?;
let endpoint = Endpoint::from_static("https://pubsub.googleapis.com")
    .call_credentials(credentials);
# Ok(())
# }
```

Tokens are cached and shared across slots; a failed fetch fails the call with `Unavailable`.

License: Apache-2.0.

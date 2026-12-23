use super::*;

#[test]
fn the_defaults_match_grpc_new() {
    let settings = RequestSettings::new();
    assert_eq!(settings.max_len(), DEFAULT_MAX_RECV_MESSAGE_SIZE);
    assert!(settings.accepted().is_empty(), "no compression by default");
}

#[test]
fn a_limit_of_none_is_the_default() {
    let settings = RequestSettings::new()
        .max_decoding_message_size(10)
        .max_decoding_message_size(None);
    assert_eq!(settings.max_len(), DEFAULT_MAX_RECV_MESSAGE_SIZE);
    let settings = RequestSettings::new().max_decoding_message_size(10);
    assert_eq!(settings.max_len(), 10);
}

#[cfg(feature = "gzip")]
#[test]
fn encodings_add_up() {
    let mut zstd_only = EnabledCompressionEncodings::default();
    #[cfg(feature = "zstd")]
    zstd_only.enable(CompressionEncoding::Zstd);
    let settings = RequestSettings::new()
        .accept_compressed(CompressionEncoding::Gzip)
        .accept_compressed_encodings(zstd_only);
    assert!(settings.accepted().is_enabled(CompressionEncoding::Gzip));
    #[cfg(feature = "zstd")]
    assert!(settings.accepted().is_enabled(CompressionEncoding::Zstd));
}

/// A service that says it takes messages of up to 10 bytes.
struct Small;

impl crate::server::Service for Small {
    async fn call(&self, _call: crate::server::Call) -> crate::Status {
        crate::Status::ok("")
    }

    fn request_settings(&self) -> RequestSettings {
        RequestSettings::new().max_decoding_message_size(10)
    }
}

/// A service that keeps the default.
struct Plain;

impl crate::server::Service for Plain {
    async fn call(&self, _call: crate::server::Call) -> crate::Status {
        crate::Status::ok("")
    }
}

struct PassLayer;

impl crate::service::Layer for PassLayer {
    async fn call(
        &self,
        call: crate::server::Call,
        next: crate::service::Next<'_>,
    ) -> crate::Status {
        next.run(call).await
    }
}

#[test]
fn a_hand_written_service_has_the_defaults() {
    use crate::server::Service;
    assert_eq!(
        Plain.request_settings().max_len(),
        DEFAULT_MAX_RECV_MESSAGE_SIZE
    );
}

#[test]
fn wrappers_pass_the_inner_services_settings_on() {
    use crate::server::Service;
    use crate::service::{InterceptedService, Layered};

    let intercepted = InterceptedService::new(Small, |req: crate::Request<()>| Ok(req));
    assert_eq!(intercepted.request_settings().max_len(), 10);
    let layered = Layered::new(Small, PassLayer);
    assert_eq!(layered.request_settings().max_len(), 10);
}

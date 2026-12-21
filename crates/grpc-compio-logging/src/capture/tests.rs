use super::*;

#[test]
fn application_keys() {
    for k in ["x-user", "authorization", "grpc-trace-bin", "trace-bin"] {
        assert!(is_application_key(k), "{k}");
    }
    for k in [
        "grpc-timeout",
        "grpc-encoding",
        "grpc-status",
        "grpc-message",
        "content-type",
        "user-agent",
        "te",
        "lb-token",
    ] {
        assert!(!is_application_key(k), "{k}");
    }
}

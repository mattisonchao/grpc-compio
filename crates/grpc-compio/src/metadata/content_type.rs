use http::HeaderValue;

/// The `content-type` header value of a gRPC call.
pub const GRPC_CONTENT_TYPE: HeaderValue = HeaderValue::from_static("application/grpc");

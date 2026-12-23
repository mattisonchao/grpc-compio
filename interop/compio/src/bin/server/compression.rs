//! The raw-call methods for gRPC's compression cases.

#[allow(clippy::wildcard_imports)]
use super::*;

/// The test service, with `UnaryCall`, `StreamingInputCall` and
/// `StreamingOutputCall` served from the raw call: gRPC's compression cases
/// need to know which request messages arrived compressed, and to compress
/// some response messages and not others. The other methods go to the
/// generated service.
pub(super) struct WithCompression(
    pub(super) TestServiceServer<Interop>,
    pub(super) RpcBehavior,
);

/// What `rpc-behavior` needs on the raw `UnaryCall`: the host name its
/// `hostname=` matches, and the behavior of calls without the header.
pub(super) struct RpcBehavior {
    pub(super) hostname: String,
    pub(super) default: Option<String>,
}

impl NamedService for WithCompression {
    const NAME: &'static str = <TestServiceServer<Interop> as NamedService>::NAME;
}

impl Service for WithCompression {
    async fn call(&self, call: Call) -> Status {
        match call.path() {
            "/grpc.testing.TestService/UnaryCall" => raw_unary(call, &self.1).await,
            "/grpc.testing.TestService/StreamingInputCall" => raw_streaming_input(call).await,
            "/grpc.testing.TestService/StreamingOutputCall" => raw_streaming_output(call).await,
            _ => self.0.call(call).await,
        }
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        self.0.call_type(method)
    }

    fn is_idempotent(&self, method: &str) -> bool {
        self.0.is_idempotent(method)
    }

    // The raw methods take gzip, the generated ones what they were given.
    fn request_settings(&self) -> grpc_compio::server::RequestSettings {
        self.0
            .request_settings()
            .accept_compressed(CompressionEncoding::Gzip)
    }
}

/// Sets up the request messages' encoding from `grpc-encoding` (gzip only),
/// and says whether the client accepts gzip responses.
pub(super) fn start_raw(call: &mut Call) -> Result<bool, Status> {
    let encoding = match call.headers().get("grpc-encoding").map(|v| v.as_bytes()) {
        None | Some(b"identity") => None,
        Some(b"gzip") => Some(CompressionEncoding::Gzip),
        Some(other) => {
            return Err(Status::unimplemented(format!(
                "unsupported grpc-encoding {:?}",
                String::from_utf8_lossy(other)
            )));
        }
    };
    call.requests.set_encoding(encoding);
    Ok(call
        .headers()
        .get("grpc-accept-encoding")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.split(',').any(|e| e.trim() == "gzip")))
}

/// A request message that says it was sent compressed must have arrived
/// compressed.
pub(super) fn check_compressed(expect: Option<&BoolValue>, compressed: bool) -> Result<(), Status> {
    if expect.is_some_and(|e| e.value) && !compressed {
        return Err(Status::invalid_argument(
            "expected a compressed message, got an uncompressed one",
        ));
    }
    Ok(())
}

pub(super) fn decode<M: prost::Message + Default>(bytes: bytes::Bytes) -> Result<M, Status> {
    M::decode(bytes).map_err(|e| Status::internal(format!("bad request message: {e}")))
}

/// The response headers: echo-initial, and `grpc-encoding: gzip` when any
/// response message goes compressed.
pub(super) fn response_headers(request: &MetadataMap, compressing: bool) -> http::HeaderMap {
    let mut headers = http::HeaderMap::new();
    if let Some(v) = request.get(ECHO_INITIAL) {
        headers.insert(
            ECHO_INITIAL,
            http::HeaderValue::from_bytes(v.as_encoded_bytes()).unwrap(),
        );
    }
    if compressing {
        headers.insert("grpc-encoding", http::HeaderValue::from_static("gzip"));
    }
    headers
}

/// The OK status, with echo-trailing in its trailers.
pub(super) fn ok_with_trailers(request: &MetadataMap) -> Status {
    let mut trailers = MetadataMap::new();
    if let Some(v) = request.get_bin(ECHO_TRAILING) {
        trailers.insert_bin(ECHO_TRAILING, v.clone());
    }
    Status::with_metadata(Code::Ok, "", trailers)
}

pub(super) async fn send(
    call: &mut Call,
    message: impl prost::Message,
    compressed: bool,
) -> Result<(), Status> {
    let bytes = message.encode_to_vec();
    if compressed {
        call.responses.send_compressed_message(gzip(&bytes)).await
    } else {
        call.responses.send_message(bytes.into()).await
    }
}

pub(super) async fn raw_unary(mut call: Call, rpc_behavior: &RpcBehavior) -> Status {
    let result = async {
        let metadata = MetadataMap::from_headers(call.headers().clone());
        behave(
            &metadata,
            &rpc_behavior.hostname,
            rpc_behavior.default.as_deref(),
        )
        .await?;
        let accepts_gzip = start_raw(&mut call)?;
        let bytes = call.requests.single().await?;
        let compressed = call.requests.is_last_message_compressed();
        let req: SimpleRequest = decode(bytes)?;
        if let (Some(report), Some(metrics)) = (
            &req.orca_per_query_report,
            call.extensions_mut().get::<CallMetricRecorder>(),
        ) {
            record_per_query(report, metrics);
        }
        check_compressed(req.expect_compressed.as_ref(), compressed)?;
        if let Some(status) = requested_status(req.response_status.as_ref(), &metadata) {
            return Err(status);
        }
        let compress = accepts_gzip && req.response_compressed.is_some_and(|c| c.value);
        call.responses
            .set_metadata(grpc_compio::metadata::MetadataMap::from_headers(
                response_headers(&metadata, compress),
            ));
        let response = SimpleResponse {
            payload: Some(payload(req.response_size)),
            ..Default::default()
        };
        send(&mut call, response, compress).await?;
        Ok(ok_with_trailers(&metadata))
    }
    .await;
    result.unwrap_or_else(|status| status)
}

pub(super) async fn raw_streaming_input(mut call: Call) -> Status {
    let result = async {
        start_raw(&mut call)?;
        let metadata = MetadataMap::from_headers(call.headers().clone());
        let mut size = 0;
        while let Some(bytes) = call.requests.message().await? {
            let compressed = call.requests.is_last_message_compressed();
            let req: StreamingInputCallRequest = decode(bytes)?;
            check_compressed(req.expect_compressed.as_ref(), compressed)?;
            size += req.payload.map_or(0, |p| p.body.len()) as i32;
        }
        call.responses
            .set_metadata(grpc_compio::metadata::MetadataMap::from_headers(
                response_headers(&metadata, false),
            ));
        let response = StreamingInputCallResponse {
            aggregated_payload_size: size,
        };
        send(&mut call, response, false).await?;
        Ok(ok_with_trailers(&metadata))
    }
    .await;
    result.unwrap_or_else(|status| status)
}

pub(super) async fn raw_streaming_output(mut call: Call) -> Status {
    let result = async {
        let accepts_gzip = start_raw(&mut call)?;
        let peer = call.remote_addr();
        let bytes = call.requests.single().await?;
        let req: StreamingOutputCallRequest = decode(bytes)?;
        let metadata = MetadataMap::from_headers(call.headers().clone());
        let compressing = accepts_gzip
            && req
                .response_parameters
                .iter()
                .any(|p| p.compressed.as_ref().is_some_and(|c| c.value));
        call.responses
            .set_metadata(grpc_compio::metadata::MetadataMap::from_headers(
                response_headers(&metadata, compressing),
            ));
        for params in &req.response_parameters {
            pause(params).await;
            let compress = compressing && params.compressed.as_ref().is_some_and(|c| c.value);
            send(&mut call, output(params, peer), compress).await?;
        }
        if let Some(status) = requested_status(req.response_status.as_ref(), &metadata) {
            return Err(status);
        }
        Ok(ok_with_trailers(&metadata))
    }
    .await;
    result.unwrap_or_else(|status| status)
}

pub(super) fn gzip(data: &[u8]) -> bytes::Bytes {
    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data).expect("writing to a Vec");
    encoder.finish().expect("writing to a Vec").into()
}

//! The compression cases.

#[allow(clippy::wildcard_imports)]
use super::*;

pub(super) fn yes(value: bool) -> Option<BoolValue> {
    Some(BoolValue { value })
}

pub(super) fn gzip(data: &[u8]) -> bytes::Bytes {
    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data).expect("writing to a Vec");
    encoder.finish().expect("writing to a Vec").into()
}

/// Calls the server could refuse as a probe must fail INVALID_ARGUMENT.
pub(super) fn probe_refused<T>(result: Result<T, Status>, what: &str) -> CaseResult {
    match result {
        Err(status) if status.code() == Code::InvalidArgument => Ok(()),
        Err(status) => Err(format!("{what}: {status}, want INVALID_ARGUMENT")),
        Ok(_) => Err(format!("{what} succeeded, want INVALID_ARGUMENT")),
    }
}

pub(super) async fn client_compressed_unary(c: &Client, channel: &Channel) -> CaseResult {
    let request = |expect| SimpleRequest {
        expect_compressed: yes(expect),
        ..simple(314159, 271828)
    };
    // The probe: an uncompressed message the request says is compressed.
    let probe = request(true).encode_to_vec().into();
    probe_refused(
        raw_call(
            channel,
            "/grpc.testing.TestService/UnaryCall",
            [(probe, false)],
        )
        .await,
        "the probe",
    )?;
    let compressing = c.clone().send_compressed(CompressionEncoding::Gzip);
    let r = compressing.unary_call(request(true)).await.map_err(err)?;
    let len = body_len(&r.get_ref().payload);
    ensure!(
        len == 314159,
        "compressed request: payload {len} bytes, want 314159"
    );
    let r = c.unary_call(request(false)).await.map_err(err)?;
    let len = body_len(&r.get_ref().payload);
    ensure!(
        len == 314159,
        "plain request: payload {len} bytes, want 314159"
    );
    Ok(())
}

pub(super) async fn server_compressed_unary(c: &Client) -> CaseResult {
    let accepting = c.clone().accept_compressed(CompressionEncoding::Gzip);
    for compressed in [true, false] {
        let request = SimpleRequest {
            response_compressed: yes(compressed),
            ..simple(314159, 271828)
        };
        let r = accepting.unary_call(request).await.map_err(err)?;
        let len = body_len(&r.get_ref().payload);
        ensure!(
            len == 314159,
            "response_compressed={compressed}: payload {len} bytes, want 314159"
        );
    }
    Ok(())
}

pub(super) async fn client_compressed_streaming(channel: &Channel) -> CaseResult {
    const PATH: &str = "/grpc.testing.TestService/StreamingInputCall";
    // The probe: one uncompressed message the request says is compressed.
    let probe = StreamingInputCallRequest {
        payload: Some(payload(27182)),
        expect_compressed: yes(true),
    };
    probe_refused(
        raw_call(channel, PATH, [(probe.encode_to_vec().into(), false)]).await,
        "the probe",
    )?;
    // The first message compressed and the second not, on one stream.
    let first = StreamingInputCallRequest {
        payload: Some(payload(27182)),
        expect_compressed: yes(true),
    };
    let second = StreamingInputCallRequest {
        payload: Some(payload(45904)),
        expect_compressed: yes(false),
    };
    let messages = [
        (gzip(&first.encode_to_vec()), true),
        (second.encode_to_vec().into(), false),
    ];
    let message = raw_call(channel, PATH, messages)
        .await
        .map_err(err)?
        .ok_or("no response message")?;
    let response = StreamingInputCallResponse::decode(message).map_err(|e| e.to_string())?;
    ensure!(
        response.aggregated_payload_size == 73086,
        "aggregated_payload_size is {}, want 73086",
        response.aggregated_payload_size
    );
    Ok(())
}

pub(super) async fn server_compressed_streaming(c: &Client) -> CaseResult {
    let accepting = c.clone().accept_compressed(CompressionEncoding::Gzip);
    let request = StreamingOutputCallRequest {
        response_parameters: [(true, 31415), (false, 92653)]
            .into_iter()
            .map(|(compressed, size)| ResponseParameters {
                size,
                compressed: yes(compressed),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let mut responses = accepting
        .streaming_output_call(request)
        .await
        .map_err(err)?
        .into_inner();
    let mut sizes = Vec::new();
    while let Some(r) = responses.message().await.map_err(err)? {
        sizes.push(body_len(&r.payload));
    }
    ensure!(
        sizes == [31415, 92653],
        "response sizes {sizes:?}, want [31415, 92653]"
    );
    Ok(())
}

/// A call sending `messages` as given (each already gzipped when flagged
/// compressed), and its one response message. It names gzip in
/// `grpc-encoding` only when a message is compressed, and always accepts
/// gzip responses, as gRPC C++'s interop client does.
pub(super) async fn raw_call(
    channel: &Channel,
    path: &str,
    messages: impl IntoIterator<Item = (bytes::Bytes, bool)>,
) -> Result<Option<bytes::Bytes>, Status> {
    let messages: Vec<_> = messages.into_iter().collect();
    let mut request = Request::new(());
    let metadata = request.metadata_mut();
    if messages.iter().any(|(_, compressed)| *compressed) {
        metadata.insert("grpc-encoding", MetadataValue::from_static("gzip"));
    }
    metadata.insert(
        "grpc-accept-encoding",
        MetadataValue::from_static("identity, gzip"),
    );
    let call = channel.call(path, request, 4 << 20).await?;
    for (message, compressed) in messages {
        if compressed {
            call.send_compressed_message(message).await?;
        } else {
            call.send_message(message).await?;
        }
    }
    call.close_send();
    call.message().await
}

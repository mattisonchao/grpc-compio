//! The basic interop cases: unary, streaming, metadata, status, cancellation, deadlines, connection scaling and soak.

#[allow(clippy::wildcard_imports)]
use super::*;

pub(super) async fn empty_unary(c: &Client) -> CaseResult {
    c.empty_call(Empty {}).await.map_err(err)?;
    Ok(())
}

pub(super) async fn large_unary(c: &Client) -> CaseResult {
    let r = c.unary_call(simple(314159, 271828)).await.map_err(err)?;
    let len = body_len(&r.get_ref().payload);
    ensure!(
        len == 314159,
        "response payload is {len} bytes, want 314159"
    );
    Ok(())
}

pub(super) async fn client_streaming(c: &Client) -> CaseResult {
    let requests = REQUEST_SIZES.map(|n| StreamingInputCallRequest {
        payload: Some(payload(n)),
        ..Default::default()
    });
    let r = c
        .streaming_input_call(stream::iter(requests))
        .await
        .map_err(err)?;
    let size = r.get_ref().aggregated_payload_size;
    ensure!(
        size == 74922,
        "aggregated_payload_size is {size}, want 74922"
    );
    Ok(())
}

pub(super) async fn server_streaming(c: &Client) -> CaseResult {
    let request = StreamingOutputCallRequest {
        response_parameters: RESPONSE_SIZES
            .iter()
            .map(|&size| ResponseParameters {
                size,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let mut responses = c
        .streaming_output_call(request)
        .await
        .map_err(err)?
        .into_inner();
    let mut sizes = Vec::new();
    while let Some(r) = responses.message().await.map_err(err)? {
        sizes.push(body_len(&r.payload) as i32);
    }
    ensure!(
        sizes == RESPONSE_SIZES,
        "response sizes {sizes:?}, want {RESPONSE_SIZES:?}"
    );
    Ok(())
}

pub(super) async fn ping_pong(c: &Client) -> CaseResult {
    let (tx, rx) = mpsc::unbounded();
    tx.unbounded_send(output_request(RESPONSE_SIZES[0], REQUEST_SIZES[0]))
        .unwrap();
    let mut responses = c.full_duplex_call(rx).await.map_err(err)?.into_inner();
    for i in 0..4 {
        if i > 0 {
            tx.unbounded_send(output_request(RESPONSE_SIZES[i], REQUEST_SIZES[i]))
                .unwrap();
        }
        let r = responses
            .message()
            .await
            .map_err(err)?
            .ok_or_else(|| format!("stream ended before response {i}"))?;
        let len = body_len(&r.payload) as i32;
        ensure!(
            len == RESPONSE_SIZES[i],
            "response {i} is {len} bytes, want {}",
            RESPONSE_SIZES[i]
        );
    }
    tx.close_channel();
    ensure!(
        responses.message().await.map_err(err)?.is_none(),
        "more responses than requests"
    );
    Ok(())
}

pub(super) async fn empty_stream(c: &Client) -> CaseResult {
    let requests = stream::iter(Vec::<StreamingOutputCallRequest>::new());
    let mut responses = c
        .full_duplex_call(requests)
        .await
        .map_err(err)?
        .into_inner();
    ensure!(
        responses.message().await.map_err(err)?.is_none(),
        "got a response to an empty stream"
    );
    Ok(())
}

pub(super) fn echo_metadata(metadata: &mut MetadataMap) {
    metadata.insert(ECHO_INITIAL, MetadataValue::from_static(INITIAL_VALUE));
    metadata.insert_bin(ECHO_TRAILING, MetadataValue::from_bytes(TRAILING_VALUE));
}

pub(super) fn check_initial(metadata: &MetadataMap) -> CaseResult {
    let got = metadata.get(ECHO_INITIAL).and_then(|v| v.to_str().ok());
    ensure!(
        got == Some(INITIAL_VALUE),
        "initial metadata {ECHO_INITIAL} is {got:?}"
    );
    Ok(())
}

pub(super) fn check_trailing(metadata: Option<&MetadataMap>) -> CaseResult {
    let got = metadata
        .and_then(|m| m.get_bin(ECHO_TRAILING))
        .and_then(|v| v.to_bytes().ok());
    ensure!(
        got.as_deref() == Some(TRAILING_VALUE),
        "trailing metadata {ECHO_TRAILING} is {got:?}"
    );
    Ok(())
}

pub(super) async fn custom_metadata(c: &Client) -> CaseResult {
    // Full duplex first: its trailers are readable from the response stream.
    let mut request = Request::new(stream::iter([output_request(314159, 271828)]));
    echo_metadata(request.metadata_mut());
    let response = c.full_duplex_call(request).await.map_err(err)?;
    check_initial(response.metadata())?;
    let mut responses = response.into_inner();
    while responses.message().await.map_err(err)?.is_some() {}
    check_trailing(responses.trailers().await.map_err(err)?.as_ref())?;

    let mut request = Request::new(simple(314159, 271828));
    echo_metadata(request.metadata_mut());
    let response = c.unary_call(request).await.map_err(err)?;
    check_initial(response.metadata())?;
    check_trailing(response.trailers()).map_err(|e| format!("unary: {e}"))
}

/// max_concurrent_streams_connection_scaling: with the server limited to two
/// streams per connection and the channel to two connections, the first two
/// full-duplex calls share a connection and the third opens another.
pub(super) async fn connection_scaling(c: &Client) -> CaseResult {
    let request = StreamingOutputCallRequest {
        response_parameters: vec![ResponseParameters {
            fill_peer_socket_address: Some(BoolValue { value: true }),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut calls = Vec::new();
    let mut peers = Vec::new();
    for i in 1..=3 {
        let (tx, rx) = mpsc::unbounded();
        tx.unbounded_send(request.clone())
            .map_err(|e| e.to_string())?;
        let mut responses = c.full_duplex_call(rx).await.map_err(err)?.into_inner();
        let response = responses
            .message()
            .await
            .map_err(err)?
            .ok_or_else(|| format!("call {i}: no response"))?;
        ensure!(
            !response.peer_socket_address.is_empty(),
            "call {i}: no peer socket address"
        );
        peers.push(response.peer_socket_address);
        calls.push((tx, responses));
    }
    ensure!(
        peers[0] == peers[1],
        "the first two calls came from {} and {}, want one connection",
        peers[0],
        peers[1]
    );
    ensure!(
        peers[2] != peers[0],
        "the third call came from {}, as the first two did, want another connection",
        peers[2]
    );
    for (i, (tx, mut responses)) in calls.into_iter().enumerate() {
        drop(tx);
        let extra = responses.message().await.map_err(err)?;
        ensure!(extra.is_none(), "call {}: an extra response", i + 1);
    }
    Ok(())
}

/// `maxConnectionsPerSubchannel` from a `--service_config_json` with
/// `connectionScaling`, if it has one.
pub(super) fn max_connections(service_config: &str) -> Option<usize> {
    let (_, rest) = service_config.split_once("\"maxConnectionsPerSubchannel\"")?;
    let digits: String = rest
        .trim_start_matches(|c: char| c == ':' || c.is_whitespace())
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

pub(super) async fn status_case(c: &Client, message: &str) -> CaseResult {
    let status = EchoStatus {
        code: 2,
        message: message.to_string(),
    };
    let check = |s: Status, what: &str| -> CaseResult {
        ensure!(
            s.code() == Code::Unknown,
            "{what}: code {:?}, want Unknown",
            s.code()
        );
        ensure!(
            s.message() == message,
            "{what}: message {:?}, want {message:?}",
            s.message()
        );
        Ok(())
    };
    let request = SimpleRequest {
        response_status: Some(status.clone()),
        ..Default::default()
    };
    match c.unary_call(request).await {
        Ok(_) => return Err("unary: call succeeded".into()),
        Err(s) => check(s, "unary")?,
    }
    let request = StreamingOutputCallRequest {
        response_status: Some(status),
        ..Default::default()
    };
    let result = async {
        let mut responses = c
            .full_duplex_call(stream::iter([request]))
            .await?
            .into_inner();
        while responses.message().await?.is_some() {}
        Ok::<_, Status>(())
    };
    match result.await {
        Ok(()) => Err("full duplex: call succeeded".into()),
        Err(s) => check(s, "full duplex"),
    }
}

pub(super) async fn unimplemented_method(c: &Client) -> CaseResult {
    match c.unimplemented_call(Empty {}).await {
        Ok(_) => Err("call succeeded".into()),
        Err(s) if s.code() == Code::Unimplemented => Ok(()),
        Err(s) => Err(format!("got {}, want Unimplemented", err(s))),
    }
}

pub(super) async fn unimplemented_service(channel: Channel) -> CaseResult {
    let c = UnimplementedServiceClient::new(channel);
    match c.unimplemented_call(Empty {}).await {
        Ok(_) => Err("call succeeded".into()),
        Err(s) if s.code() == Code::Unimplemented => Ok(()),
        Err(s) => Err(format!("got {}, want Unimplemented", err(s))),
    }
}

pub(super) async fn cancel_after_begin(c: &Client) -> CaseResult {
    // A client stream that never sends: the call can only end by cancelling.
    let requests = stream::pending::<StreamingInputCallRequest>();
    match cancel_after(c.streaming_input_call(requests), Duration::from_millis(200)).await {
        None => Ok(()),
        Some(Ok(_)) => Err("call succeeded before it was cancelled".into()),
        Some(Err(s)) => Err(format!("call ended before it was cancelled: {}", err(s))),
    }
}

pub(super) async fn cancel_after_first_response(c: &Client) -> CaseResult {
    let (tx, rx) = mpsc::unbounded();
    tx.unbounded_send(output_request(31415, 27182)).unwrap();
    let mut responses = c.full_duplex_call(rx).await.map_err(err)?.into_inner();
    let first: Option<StreamingOutputCallResponse> = responses.message().await.map_err(err)?;
    ensure!(first.is_some(), "no first response");
    // Dropping the response stream resets the call.
    drop(responses);
    drop(tx);
    Ok(())
}

pub(super) async fn timeout_on_sleeping_server(c: &Client) -> CaseResult {
    let mut request = Request::new(stream::iter([output_request(31415, 27182)]));
    request.set_timeout(Duration::from_millis(1));
    let result = async {
        let mut responses = c.full_duplex_call(request).await?.into_inner();
        while responses.message().await?.is_some() {}
        Ok::<_, Status>(())
    };
    match result.await {
        Err(s) if s.code() == Code::DeadlineExceeded => Ok(()),
        Err(s) => Err(format!("got {}, want DeadlineExceeded", err(s))),
        // The spec allows a server fast enough to answer within 1ms.
        Ok(()) => Ok(()),
    }
}

pub(super) async fn soak(
    endpoint: &Endpoint,
    c: &Client,
    wrap: &Wrap,
    flags: &Flags,
    new_channel: bool,
) -> CaseResult {
    let iterations: u32 = flags.num("soak_iterations", 10)?;
    let max_failures: u32 = flags.num("soak_max_failures", 0)?;
    let max_latency =
        Duration::from_millis(flags.num("soak_per_iteration_max_acceptable_latency_ms", 1000)?);
    let overall = Duration::from_secs(flags.num("soak_overall_timeout_seconds", 60)?);
    let start = Instant::now();
    let mut failures = 0;
    for i in 0..iterations {
        ensure!(
            start.elapsed() < overall,
            "soak ran past {overall:?} at iteration {i}"
        );
        let began = Instant::now();
        let result = if new_channel {
            let channel = endpoint.connect().await.map_err(|e| e.to_string())?;
            large_unary(&wrap.client(channel)).await
        } else {
            large_unary(c).await
        };
        let latency = began.elapsed();
        if let Err(e) = result.and_then(|()| {
            ensure!(
                latency <= max_latency,
                "latency {latency:?} over {max_latency:?}"
            );
            Ok(())
        }) {
            eprintln!("soak iteration {i} failed: {e}");
            failures += 1;
        }
    }
    ensure!(
        failures <= max_failures,
        "{failures} of {iterations} iterations failed"
    );
    Ok(())
}

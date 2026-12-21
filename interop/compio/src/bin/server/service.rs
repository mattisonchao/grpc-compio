//! The test service: `grpc.testing.TestService` as the interop test descriptions define it.

#[allow(clippy::wildcard_imports)]
use super::*;

impl TestService for Interop {
    async fn empty_call(&self, request: Request<Empty>) -> Result<Response<Empty>, Status> {
        behave(
            request.metadata(),
            &self.hostname,
            self.default_behavior.as_deref(),
        )
        .await?;
        let mut response = Response::new(Empty {});
        echo_metadata(request.metadata(), &mut response);
        Ok(response)
    }

    async fn unary_call(
        &self,
        request: Request<SimpleRequest>,
    ) -> Result<Response<SimpleResponse>, Status> {
        behave(
            request.metadata(),
            &self.hostname,
            self.default_behavior.as_deref(),
        )
        .await?;
        let metadata = request.metadata().clone();
        if let (Some(report), Some(metrics)) = (
            &request.get_ref().orca_per_query_report,
            CallMetricRecorder::from_request(&request),
        ) {
            record_per_query(report, metrics);
        }
        let req = request.into_inner();
        check_not_expecting_compression(req.expect_compressed.as_ref())?;
        if let Some(status) = requested_status(req.response_status.as_ref(), &metadata) {
            return Err(status);
        }
        let mut response = Response::new(SimpleResponse {
            payload: Some(payload(req.response_size)),
            // No Google credentials here: the username is the bearer token, for
            // the per_call_creds case.
            username: if req.fill_username {
                bearer_token(&metadata).unwrap_or_default()
            } else {
                String::new()
            },
            ..Default::default()
        });
        echo_metadata(&metadata, &mut response);
        Ok(response)
    }

    async fn cacheable_unary_call(
        &self,
        request: Request<SimpleRequest>,
    ) -> Result<Response<SimpleResponse>, Status> {
        self.unary_call(request).await
    }

    type StreamingOutputCallStream = ResponseStream;

    async fn streaming_output_call(
        &self,
        request: Request<StreamingOutputCallRequest>,
    ) -> Result<Response<Self::StreamingOutputCallStream>, Status> {
        let peer = request.remote_addr();
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        let status = requested_status(req.response_status.as_ref(), &metadata);
        let responses = stream::iter(req.response_parameters).then(move |params| async move {
            pause(&params).await;
            Ok(output(&params, peer))
        });
        let responses = responses.chain(stream::iter(status.map(Err)));
        let mut response = Response::new(responses.boxed_local());
        echo_metadata(&metadata, &mut response);
        Ok(response)
    }

    async fn streaming_input_call(
        &self,
        request: Request<Streaming<StreamingInputCallRequest>>,
    ) -> Result<Response<StreamingInputCallResponse>, Status> {
        let metadata = request.metadata().clone();
        let mut requests = request.into_inner();
        let mut size = 0;
        while let Some(req) = requests.message().await? {
            check_not_expecting_compression(req.expect_compressed.as_ref())?;
            size += req.payload.map_or(0, |p| p.body.len()) as i32;
        }
        let mut response = Response::new(StreamingInputCallResponse {
            aggregated_payload_size: size,
        });
        echo_metadata(&metadata, &mut response);
        Ok(response)
    }

    type FullDuplexCallStream = ResponseStream;

    async fn full_duplex_call(
        &self,
        request: Request<Streaming<StreamingOutputCallRequest>>,
    ) -> Result<Response<Self::FullDuplexCallStream>, Status> {
        let peer = request.remote_addr();
        let metadata = request.metadata().clone();
        let mut requests = request.into_inner();
        // Read the first request before answering: if it asks for a status,
        // the call fails before any response headers are sent, so the client
        // sees the error on the call itself.
        let first = requests.message().await?;
        let mut state = Duplex {
            requests,
            pending: VecDeque::new(),
            metadata: metadata.clone(),
            done: first.is_none(),
            server_metrics: self.server_metrics.clone(),
            oob_lock: Rc::clone(&self.oob),
            oob: None,
        };
        if let Some(req) = &first {
            if let Some(status) = requested_status(req.response_status.as_ref(), &metadata) {
                return Err(status);
            }
            state.report_oob(req.orca_oob_report.as_ref()).await;
            state
                .pending
                .extend(req.response_parameters.iter().cloned());
        }
        // Answers each request as it arrives, so ping-pong works.
        let responses = stream::unfold(state, move |mut s| async move {
            loop {
                if s.done {
                    return None;
                }
                if let Some(params) = s.pending.pop_front() {
                    pause(&params).await;
                    return Some((Ok(output(&params, peer)), s));
                }
                match s.requests.message().await {
                    Ok(Some(req)) => {
                        if let Some(status) =
                            requested_status(req.response_status.as_ref(), &s.metadata)
                        {
                            s.done = true;
                            return Some((Err(status), s));
                        }
                        s.report_oob(req.orca_oob_report.as_ref()).await;
                        s.pending.extend(req.response_parameters);
                    }
                    Ok(None) => return None,
                    Err(status) => {
                        s.done = true;
                        return Some((Err(status), s));
                    }
                }
            }
        });
        let mut response = Response::new(responses.boxed_local());
        echo_metadata(&metadata, &mut response);
        Ok(response)
    }

    type HalfDuplexCallStream = ResponseStream;

    async fn half_duplex_call(
        &self,
        request: Request<Streaming<StreamingOutputCallRequest>>,
    ) -> Result<Response<Self::HalfDuplexCallStream>, Status> {
        let peer = request.remote_addr();
        let metadata = request.metadata().clone();
        let mut requests = request.into_inner();
        let mut params = Vec::new();
        while let Some(req) = requests.message().await? {
            params.extend(req.response_parameters);
        }
        let responses = stream::iter(params).then(move |params| async move {
            pause(&params).await;
            Ok(output(&params, peer))
        });
        let mut response = Response::new(responses.boxed_local());
        echo_metadata(&metadata, &mut response);
        Ok(response)
    }

    async fn unimplemented_call(&self, _: Request<Empty>) -> Result<Response<Empty>, Status> {
        Err(Status::unimplemented(
            "UnimplementedCall is not implemented",
        ))
    }
}

pub(super) struct Duplex {
    requests: Streaming<StreamingOutputCallRequest>,
    pending: VecDeque<ResponseParameters>,
    metadata: MetadataMap,
    done: bool,
    server_metrics: ServerMetricRecorder,
    oob_lock: Rc<OobLock>,
    /// Held from this call's first `orca_oob_report` until it ends.
    oob: Option<OobGuard>,
}

impl Duplex {
    /// Sets the out-of-band metrics to `report`, if the request has one.
    async fn report_oob(&mut self, report: Option<&TestOrcaReport>) {
        let Some(report) = report else {
            return;
        };
        if self.oob.is_none() {
            self.oob = Some(self.oob_lock.acquire().await);
        }
        set_oob(report, &self.server_metrics);
    }
}

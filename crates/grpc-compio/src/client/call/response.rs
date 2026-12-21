use super::*;

/// The error of a response with no message for a call that expects one.
pub(super) const NO_MESSAGE: &str = "received no response message for a call that expects one";

/// The status of a response with HTTP status `status` and no gRPC status,
/// as gRPC's HTTP-to-gRPC status mapping.
pub(super) fn status_of_http(status: StatusCode) -> Status {
    let code = match status.as_u16() {
        400 => Code::Internal,
        401 => Code::Unauthenticated,
        403 => Code::PermissionDenied,
        404 => Code::Unimplemented,
        429 | 502 | 503 | 504 => Code::Unavailable,
        _ => Code::Unknown,
    };
    let mut message = format!("unexpected HTTP status code received from server: {status}");
    if status == StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE {
        // What an HTTP/2 or HTTP/3 server answers a header block over its
        // limit; the gRPC mapping has no code of its own for it.
        message.push_str(" (the request metadata is bigger than the server takes)");
    }
    Status::new(code, message)
}

/// The status of a response that ended without a `grpc-status`: UNKNOWN,
/// as gRPC's HTTP-to-gRPC mapping gives a 200 response with no gRPC status
/// (gRPC C++, grpc-go and tonic do the same).
pub(crate) fn missing_grpc_status() -> Status {
    Status::unknown("the response ended without a grpc-status")
}

/// The status of a call whose deadline passed.
pub(crate) fn deadline_exceeded() -> Status {
    Status::deadline_exceeded("the call's deadline passed")
}

/// The response messages of a streaming call, for `Streaming`.
pub(crate) struct ResponseSource {
    pub(crate) stream: Rc<ClientStream>,
    /// The task sending the request messages. It stops when the response
    /// ends, as the request has no use then: the stream's send side is
    /// already reset, but the task may be waiting on the caller's request
    /// stream, which is dropped with it.
    pub(crate) sender: Option<rt::JoinHandle<()>>,
    pub(crate) deadline_timer: Option<Pin<Box<dyn Future<Output = ()>>>>,
}

impl MessageSource for ResponseSource {
    fn poll_message(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Bytes>, Status>> {
        if let Poll::Ready(result) = self.stream.poll_message(cx) {
            if !matches!(result, Ok(Some(_))) {
                self.sender = None;
            }
            return Poll::Ready(result);
        }
        if let Some(timer) = &mut self.deadline_timer
            && timer.as_mut().poll(cx).is_ready()
        {
            self.deadline_timer = None;
            self.sender = None;
            return Poll::Ready(Err(self.stream.expire()));
        }
        Poll::Pending
    }

    fn poll_trailers(
        &mut self,
        _cx: &mut Context<'_>,
    ) -> Poll<Result<Option<MetadataMap>, Status>> {
        let call = self.stream.call.borrow();
        if let Some(status) = &call.status
            && status.code() != Code::Ok
        {
            return Poll::Ready(Err(status.clone()));
        }
        let trailers = call
            .trailers
            .clone()
            .map(|t| MetadataMap::from_headers(t.into_sanitized_headers()));
        Poll::Ready(Ok(trailers))
    }

    fn buffered(&self) -> usize {
        self.stream.buffered_bytes()
    }

    fn is_end_stream(&self) -> bool {
        self.stream.is_end_stream()
    }
}

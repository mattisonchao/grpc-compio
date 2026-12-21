use super::*;

impl Call {
    /// Runs `event` on each tap.
    pub(super) fn tap(&self, event: impl Fn(&dyn Tap)) {
        for tap in &self.taps {
            event(tap.as_ref());
        }
    }

    /// The error of a send on a call that can't send.
    pub(super) fn send_error(&self) -> Status {
        match &self.status {
            Some(status) if status.code() != Code::Ok => status.clone(),
            // A connection closed on purpose says why: CANCELLED for
            // `Channel::close`.
            _ => self
                .stream
                .closed()
                .unwrap_or_else(|| Status::unavailable("the call can't send any more")),
        }
    }

    pub(super) fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Status>> {
        while let Some(len) = self.outbox.next_len() {
            if self.awaiting_attempt() {
                // Kept in the replay buffer for the next attempt.
                self.outbox.clear();
                break;
            }
            if self.sending == Sending::Gone {
                return Poll::Ready(Err(self.send_error()));
            }
            let sent = match ready!(self.stream.poll_capacity(cx, len)) {
                Ok(()) => self
                    .outbox
                    .pop()
                    .is_none_or(|chunk| self.stream.send_data(chunk).is_ok()),
                Err(_) => false,
            };
            if !sent {
                if self.retries_sends() {
                    // Another attempt may replay it; the response side
                    // learns how this one failed.
                    self.outbox.clear();
                    break;
                }
                self.sending = Sending::Gone;
            }
        }
        Poll::Ready(Ok(()))
    }

    pub(super) fn close_send(&mut self) {
        if self.sending != Sending::Open {
            return;
        }
        self.close_buffered();
        if self.awaiting_attempt() {
            // The next attempt replays the request, ended.
            self.outbox.clear();
            self.sending = Sending::Closed;
            return;
        }
        // Back to back: the transport holds what it can't send yet. The
        // end rides on the last piece, so a request whose last message is
        // still queued ends with its DATA frame, not an empty one after it.
        let mut next = self.outbox.pop();
        while let Some(chunk) = next.take() {
            next = self.outbox.pop();
            let sent = match next {
                Some(_) => self.stream.send_data(chunk),
                None => self.stream.send_last_data(chunk),
            };
            if sent.is_err() {
                self.sending = Sending::Gone;
                self.outbox.clear();
                return;
            }
            if next.is_none() {
                self.sending = Sending::Closed;
                return;
            }
        }
        self.stream.close_send();
        self.sending = Sending::Closed;
    }

    /// The response has ended: a request still being sent has no use any
    /// more, so it stops (RST_STREAM with NO_ERROR).
    pub(super) fn stop_sending(&mut self) {
        if self.sending == Sending::Open {
            self.stream.reset(Reset::NoError);
            self.sending = Sending::Gone;
            self.outbox.clear();
        }
    }

    /// Ends the call with `status` if it hasn't ended, running its hooks.
    /// Returns the call's final status.
    pub(super) fn end(&mut self, status: Status) -> Status {
        if let Some(ended) = &self.status {
            return ended.clone();
        }
        let mut status = if status.code() == Code::Ok && self.expects_one && !self.received {
            Status::internal(NO_MESSAGE)
        } else {
            status
        };
        self.call_hooks.end(&mut status);
        self.status = Some(status.clone());
        self.drop_attempts();
        let retry_stats = self.retry_stats;
        for tap in std::mem::take(&mut self.taps) {
            tap.on_end(&status, retry_stats);
        }
        if status.code() == Code::Ok
            && let Some(throttle) = &self.throttle
        {
            let mut throttler = throttle.get();
            if let Some(t) = &mut throttler {
                t.record_success();
            }
            throttle.set(throttler);
        }
        if let Some(trace) = &mut self.trace {
            trace.retry_delay(retry_stats.retry_delay);
            trace.end(&status);
        }
        for hook in std::mem::take(&mut self.hooks) {
            hook(&status, self.trailers.as_ref(), self.received_head);
        }
        status
    }

    /// Ends the call early with `status`, resetting the stream.
    pub(super) fn abort(&mut self, status: Status, reset: Reset) -> Status {
        if self.status.is_none() {
            self.stream.reset(reset);
            self.sending = Sending::Gone;
            self.receiving = Receiving::Done;
            self.outbox.clear();
        }
        self.end(status)
    }

    /// The transport failed the call with `status`.
    pub(super) fn fail(&mut self, status: Status) -> Status {
        // The server cancelled it as its deadline passed.
        let status = if status.code() == Code::Cancelled
            && self.deadline.is_some_and(|deadline| rt::now() >= deadline)
        {
            deadline_exceeded()
        } else {
            status
        };
        self.receiving = Receiving::Done;
        self.sending = Sending::Gone;
        self.end(status)
    }

    /// Ready with the status once the call's handle is cancelled.
    pub(super) fn poll_cancel(&mut self, cx: &mut Context<'_>) -> Option<Status> {
        let handle = self.cancel.as_ref()?;
        let cancelled = pin!(handle.cancelled()).poll(cx).is_ready();
        if !cancelled {
            return None;
        }
        self.cancel = None;
        if self.status.is_none() {
            self.tap(|tap| tap.on_cancel());
        }
        Some(self.abort(Status::cancelled("the call was cancelled"), Reset::Cancel))
    }

    /// Ready once the response head has been handled.
    pub(super) fn poll_head(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Status>> {
        match &self.receiving {
            Receiving::Head => {
                let head = if self.retrying.is_some() {
                    ready!(self.poll_attempts(cx))
                } else {
                    ready!(self.stream.poll_head(cx, false))
                };
                Poll::Ready(match head {
                    Ok(head) => self.on_head(head.status, head.headers, head.end_stream),
                    Err(status) => Err(self.fail(status)),
                })
            }
            Receiving::Body | Receiving::Trailers => Poll::Ready(Ok(())),
            Receiving::Done => Poll::Ready(match &self.status {
                Some(status) if status.code() != Code::Ok => Err(status.clone()),
                _ => Ok(()),
            }),
        }
    }

    pub(super) fn on_head(
        &mut self,
        http_status: StatusCode,
        headers: HeaderMap,
        end_stream: bool,
    ) -> Result<(), Status> {
        self.received_head = true;
        let grpc_status = if end_stream {
            Status::from_header_map(&headers)
        } else {
            None
        };
        // As gRPC C++'s CheckServerMetadata (grpc/grpc at 9e14164,
        // src/core/ext/filters/http/client/http_client_filter.cc:59-74): a
        // `grpc-status` wins over `:status`, in headers that end the stream
        // or not; only without one does a non-200 `:status` map to a code.
        if !headers.contains_key(Status::GRPC_STATUS) {
            if http_status != StatusCode::OK {
                let status = status_of_http(http_status);
                return Err(self.abort(status, Reset::Cancel));
            }
            let grpc = headers
                .get(http::header::CONTENT_TYPE)
                .is_some_and(|v| v.as_bytes().starts_with(b"application/grpc"));
            if !grpc {
                let status = Status::unknown(format!(
                    "the response's content-type is not gRPC: {:?}",
                    headers.get(http::header::CONTENT_TYPE)
                ));
                return Err(self.abort(status, Reset::Cancel));
            }
        }
        let size = header_limits::response_size(&headers);
        if let Err(status) = self.header_limits.check_received(size, "response metadata") {
            return Err(self.abort(status, Reset::Cancel));
        }
        if !end_stream {
            let mut metadata = MetadataMap::from_headers(headers);
            if let Some(hook) = &mut self.on_headers
                && let Err(status) = hook(&mut metadata)
            {
                return Err(self.abort(status, Reset::Cancel));
            }
            self.tap(|tap| tap.on_headers(&metadata));
            if let Err(status) = self.call_hooks.response_headers(&mut metadata) {
                return Err(self.abort(status, Reset::Cancel));
            }
            self.headers = Some(metadata);
            self.receiving = Receiving::Body;
            return Ok(());
        }
        // Trailers-Only: the head is the whole response.
        let status = grpc_status.unwrap_or_else(missing_grpc_status);
        let trailers = MetadataMap::from_headers(headers);
        self.tap(|tap| tap.on_trailers(&trailers));
        self.headers = Some(trailers.clone());
        self.trailers = Some(trailers);
        self.receiving = Receiving::Done;
        self.stop_sending();
        let status = self.end(status);
        if status.code() == Code::Ok {
            Ok(())
        } else {
            Err(status)
        }
    }

    /// Gives back the window of what has arrived of a message that is
    /// longer than that: it can't be read before the rest comes, and the
    /// rest can't come through a full window.
    pub(super) fn release_partial(&mut self) {
        let buffered = self.deframer.buffered();
        if self.deframer.next_len().is_some_and(|len| len > buffered) {
            self.stream.release_capacity(buffered - self.released_early);
            self.released_early = buffered;
        }
    }

    pub(super) fn poll_message(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Bytes>, Status>> {
        ready!(self.poll_head(cx))?;
        loop {
            let before = self.deframer.buffered();
            match self.deframer.take_message() {
                Ok(Some(message)) => {
                    self.received = true;
                    // Window goes back to the server as messages are read.
                    let used = before - self.deframer.buffered();
                    let early = self.released_early.min(used);
                    self.released_early -= early;
                    self.stream.release_capacity(used - early);
                    let size = self.deframer.last_wire_len();
                    self.tap(|tap| tap.on_message_received(&message, size));
                    if let Some(trace) = &mut self.trace {
                        let compressed = self.deframer.is_last_compressed();
                        let size = MessageSize::new(Some(message.len()), size, compressed);
                        trace.message_received(size);
                    }
                    if let Some(socket) = &self.socket {
                        socket.message_received();
                    }
                    // The taps saw it as it arrived; the caller gets it as
                    // the hooks leave it.
                    if self.call_hooks.is_empty() {
                        return Poll::Ready(Ok(Some(message)));
                    }
                    return Poll::Ready(match self.call_hooks.response(message) {
                        Ok(message) => Ok(Some(message)),
                        Err(status) => Err(self.abort(status, Reset::Cancel)),
                    });
                }
                Ok(None) => {}
                Err(status) => return Poll::Ready(Err(self.abort(status, Reset::Cancel))),
            }
            match self.receiving {
                Receiving::Body => match ready!(self.stream.poll_data(cx, false)) {
                    Some(Ok(data)) => {
                        self.deframer.push(data);
                        self.release_partial();
                    }
                    Some(Err(status)) => return Poll::Ready(Err(self.fail(status))),
                    None => {
                        if self.deframer.buffered() > 0 {
                            let status =
                                Status::internal("the response ended in the middle of a message");
                            return Poll::Ready(Err(self.abort(status, Reset::ProtocolError)));
                        }
                        self.receiving = Receiving::Trailers;
                    }
                },
                Receiving::Trailers => {
                    let trailers = ready!(self.stream.poll_trailers(cx));
                    let size = trailers.as_ref().map_or(0, header_limits::headers_size);
                    if let Err(status) =
                        self.header_limits.check_received(size, "response trailers")
                    {
                        return Poll::Ready(Err(self.abort(status, Reset::Cancel)));
                    }
                    let status = trailers
                        .as_ref()
                        .and_then(Status::from_header_map)
                        .unwrap_or_else(missing_grpc_status);
                    self.trailers = trailers.map(MetadataMap::from_headers);
                    if let Some(trailers) = &self.trailers {
                        self.tap(|tap| tap.on_trailers(trailers));
                    }
                    self.receiving = Receiving::Done;
                    self.stop_sending();
                    self.end(status);
                }
                Receiving::Done => {
                    return Poll::Ready(match &self.status {
                        Some(status) if status.code() != Code::Ok => Err(status.clone()),
                        _ => Ok(None),
                    });
                }
                Receiving::Head => unreachable!("the head was handled"), // coverage: unreachable (the head was handled above)
            }
        }
    }
}

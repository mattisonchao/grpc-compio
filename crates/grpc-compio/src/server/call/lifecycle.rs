use super::*;

impl<S: ServerStream> CallState<S> {
    /// The call's stream. Only a shielded call whose handler runs on alone
    /// has none, and then nothing asks for it: its reads and sends fail
    /// before they reach it, and it has ended.
    pub(super) fn stream(&self) -> &S {
        self.stream
            .as_ref()
            .expect("a stream until the handler runs alone")
    }

    pub(super) fn stream_mut(&mut self) -> &mut S {
        self.stream
            .as_mut()
            .expect("a stream until the handler runs alone")
    }

    /// Reads whatever request frames have arrived. Ready when the client is
    /// gone.
    pub(super) fn poll_inbound(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let mut news = false;
        while !self.inbound.ended && self.inbound.over_budget.is_none() {
            match self.stream_mut().poll_data(cx) {
                Poll::Pending => break,
                Poll::Ready(Some(Err(_))) => return Poll::Ready(()),
                Poll::Ready(Some(Ok(data))) => {
                    self.inbound.held += data.len();
                    self.inbound.deframer.push(data);
                    if let Err(status) = self.inbound.account() {
                        // Nothing more is read: the call ends with this.
                        self.inbound.release();
                        self.inbound.over_budget = Some(self.fail(status));
                    }
                }
                Poll::Ready(None) => self.inbound.ended = true,
            }
            news = true;
        }
        if news {
            wake_other(&mut self.inbound.reader, cx);
        }
        Poll::Pending
    }

    /// Moves queued messages to the transport as its window allows, the
    /// headers first. Ready when the handler should run again: a send it
    /// waits on has room now, or the call failed.
    pub(super) fn poll_outbound(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let must_head = match self.outbound.head {
            Head::Sent | Head::Refused => false,
            Head::Wanted => true,
            Head::Pending => !self.outbound.outbox.is_empty(),
        };
        if must_head && !self.send_head() {
            return Poll::Ready(());
        }
        while let Some(len) = self.outbound.outbox.next_len() {
            match self.stream_mut().poll_capacity(cx, len) {
                Poll::Pending => break,
                Poll::Ready(Err(_)) => return self.lost_client(),
                Poll::Ready(Ok(())) => {
                    let piece = self.outbound.outbox.pop().expect("next_len saw a piece");
                    if self.stream_mut().send_data(piece).is_err() {
                        return self.lost_client();
                    }
                }
            }
        }
        let outbound = &mut self.outbound;
        if outbound.sender.is_some() && !outbound.outbox.is_full() {
            wake_other(&mut outbound.sender, cx);
            return Poll::Ready(());
        }
        Poll::Pending
    }

    /// The client went away mid-send: the call fails as cancelled.
    pub(super) fn lost_client(&mut self) -> Poll<()> {
        self.outbound.outbox.clear();
        self.lost = true;
        self.fail(Status::cancelled("the client is gone"));
        Poll::Ready(())
    }

    /// Sends the response headers; false (and the call failed) when the
    /// client is gone.
    pub(super) fn send_head(&mut self) -> bool {
        let mut head = Response::new(());
        if let Err(status) = self.hook_headers() {
            self.fail(status);
        }
        if let Some(observed) = &self.observed {
            observed.response_headers(&mut self.outbound.metadata);
        }
        *head.headers_mut() = std::mem::take(&mut self.outbound.metadata);
        // The transport frames the body: a content-length from the handler or
        // a hook would contradict it (#200).
        head.headers_mut().remove(CONTENT_LENGTH);
        head.headers_mut()
            .insert(CONTENT_TYPE, self.outbound.content_type.clone());
        let size = header_limits::response_size(head.headers());
        let limit = self.stream().peer_header_limit();
        if let Err(status) = header_limits::check_peer_limit(size, limit, "response metadata") {
            self.outbound.head = Head::Refused;
            self.outbound.outbox.clear();
            self.fail(status);
            return false;
        }
        if self.stream_mut().send_headers(head, false).is_err() {
            self.lost = true;
            self.fail(Status::cancelled("the client is gone"));
            return false;
        }
        self.outbound.head = Head::Sent;
        true
    }

    /// Gives the transport back the window of bytes the handler is done
    /// with (see [`Inbound::returnable`]).
    pub(super) fn give_back(&mut self, waits: bool) {
        let n = self.inbound.returnable(waits);
        if n > 0 {
            self.stream_mut().release_capacity(n);
            self.inbound.held -= n;
        }
    }

    pub(super) fn end_trace(&mut self, status: &Status) {
        if let Some(trace) = &mut self.trace {
            trace.end(status);
        }
    }

    /// The call ends `status`, CANCELLED, with nothing more going out (the
    /// client is gone): its hooks, span and observer end with it.
    pub(super) fn end_unsent(&mut self, status: Status) {
        // A change a hook makes here has no effect.
        self.hooks.end(&mut status.clone());
        self.end_trace(&status);
        if let Some(observed) = self.observed.take() {
            observed.end_cancelled(&status);
        }
        self.ended = Some(status);
    }

    /// The client is gone before the status could go out, though no reset
    /// was seen yet.
    pub(super) fn end_early(&mut self) {
        self.end_unsent(Status::cancelled("the client is gone"));
    }

    /// `status`, or the one that goes out instead when the header block
    /// carrying it would be too big for the client.
    pub(super) fn fit(&self, status: Status) -> Status {
        let limit = self.stream().peer_header_limit();
        if limit.is_none() {
            return status;
        }
        let mut block = HeaderMap::new();
        put_status(&status, &mut block);
        let (size, what) = if self.outbound.head == Head::Sent {
            (header_limits::headers_size(&block), "response trailers")
        } else {
            let content_type = self.outbound.content_type.as_bytes();
            let size = header_limits::response_size(&self.outbound.metadata)
                + header_limits::field_size(CONTENT_TYPE.as_str(), content_type)
                + header_limits::headers_size(&block);
            (size, "response metadata")
        };
        match header_limits::check_peer_limit(size, limit, what) {
            Ok(()) => status,
            Err(too_big) => too_big,
        }
    }

    /// Whether `status` is the one the reads and sends of a shielded call's
    /// handler fail with once its caller is gone: a handler that ends with
    /// it met the missing caller, and failed for no fault of its own.
    pub(super) fn is_left(&self, status: &Status) -> bool {
        self.left
            .as_ref()
            .is_some_and(|left| left.code() == status.code() && left.message() == status.message())
    }

    /// `outcome` ended the call for its client, and the handler of a
    /// shielded call runs on: the call ends as it would otherwise, and the
    /// handler's reads and sends fail `Cancelled` from now on.
    pub(super) fn leave(&mut self, outcome: Outcome) {
        let why = match outcome {
            Outcome::Expired => "the deadline passed",
            _ => "the client is gone",
        };
        self.finish(outcome);
        self.left = Some(Status::cancelled(why));
        // The stream goes now, as it would with the call's task: the
        // transport ends it as it always did, and nothing uses it again.
        self.stream = None;
    }

    /// Ends the call: what is queued goes out, then the status, in trailers
    /// or as Trailers-Only. Only the first call does anything.
    pub(crate) fn finish(&mut self, outcome: Outcome) {
        if self.finished {
            return;
        }
        self.finished = true;
        // No read takes what is buffered any more.
        self.inbound.release();
        let mut status = match outcome {
            Outcome::Done(status) | Outcome::Lost(status) => status,
            Outcome::Panicked(_) => Status::unknown(HANDLER_PANICKED),
            Outcome::Expired => {
                // Too late for the queued messages.
                self.outbound.outbox.clear();
                Status::deadline_exceeded("deadline exceeded")
            }
            Outcome::Gone => {
                return self.end_unsent(Status::cancelled("the client reset the call"));
            }
            Outcome::Cancelled => {
                return self.end_unsent(Status::cancelled(SHUTDOWN_CANCELLED));
            }
        };
        let needs_head = match self.outbound.head {
            Head::Sent | Head::Refused => false,
            Head::Wanted => true,
            Head::Pending => !self.outbound.outbox.is_empty(),
        };
        // The hooks see the response headers before they go out (and count
        // against what the client takes).
        if needs_head && let Err(panicked) = self.hook_headers() {
            status = panicked;
        }
        if needs_head && !self.send_head() {
            match (&self.outbound.head, &self.failed) {
                // The headers are too big for the client: the call ends
                // Trailers-Only, with why.
                (Head::Refused, Some(failed)) => status = failed.clone(),
                _ => return self.end_early(),
            }
        }
        // h2 holds data beyond the window until it opens: at most the
        // outbox's limit plus one message.
        while let Some(piece) = self.outbound.outbox.pop() {
            if self.stream_mut().send_data(piece).is_err() {
                return self.end_early();
            }
        }
        // The hooks see the status that goes out, and have the last word on
        // it: one too big for the client is replaced first, and again if a
        // hook made it too big.
        status = self.fit(status);
        self.hooks.end(&mut status);
        let limit = self.stream().peer_header_limit();
        let (end, status) = if self.outbound.head == Head::Sent {
            let mut trailers = HeaderMap::new();
            put_status(&status, &mut trailers);
            let size = header_limits::headers_size(&trailers);
            let (trailers, status) =
                match header_limits::check_peer_limit(size, limit, "response trailers") {
                    Ok(()) => (trailers, status),
                    Err(too_big) => {
                        let mut trailers = HeaderMap::new();
                        put_status(&too_big, &mut trailers);
                        (trailers, too_big)
                    }
                };
            (self.stream_mut().send_trailers(trailers), status)
        } else {
            let content_type = self.outbound.content_type.clone();
            let answer = trailers_only(
                StatusCode::OK,
                content_type.clone(),
                &mut self.outbound.metadata,
                &status,
            );
            let size = header_limits::response_size(answer.headers());
            let (answer, status) =
                match header_limits::check_peer_limit(size, limit, "response metadata") {
                    Ok(()) => (answer, status),
                    Err(too_big) => {
                        let mut none = HeaderMap::new();
                        let answer =
                            trailers_only(StatusCode::OK, content_type, &mut none, &too_big);
                        (answer, too_big)
                    }
                };
            (self.stream_mut().send_headers(answer, true), status)
        };
        // A client gone by now has nothing more to hear.
        let _ = end;
        self.end_trace(&status);
        self.ended = Some(status.clone());
        if let Some(observed) = self.observed.take() {
            observed.end(&status);
        }
    }
}

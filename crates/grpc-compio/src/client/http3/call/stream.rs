use super::*;

pub(super) fn code(reset: Reset) -> H3Code {
    match reset {
        Reset::Cancel => H3Code::H3_REQUEST_CANCELLED,
        Reset::NoError => H3Code::H3_NO_ERROR,
        Reset::ProtocolError => H3Code::H3_GENERAL_PROTOCOL_ERROR,
    }
}

impl CallStream for H3Call {
    fn closed(&self) -> Option<Status> {
        self.http3.closed()
    }

    fn refused(&self) -> bool {
        self.refused
    }

    fn peer(&self) -> Peer {
        peer_of(&self.http3.connection)
    }

    /// The send in flight is the back-pressure: QUIC takes it once the
    /// server's window has room, and the next piece waits for it.
    fn poll_capacity(
        &mut self,
        cx: &mut Context<'_>,
        _len: usize,
    ) -> Poll<Result<(), StreamClosed>> {
        if self.closed_now(cx).is_some() {
            return Poll::Ready(Err(StreamClosed));
        }
        let sent = self.drive(cx);
        if sent.is_pending() {
            self.send_waiter = Some(cx.waker().clone());
        }
        sent
    }

    /// Queues `chunk` after the send in flight; it starts on the next poll
    /// of either side of the call.
    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed> {
        if matches!(self.sending, Sending::Done) {
            return Err(StreamClosed);
        }
        let stop = self.stop_send.clone();
        self.then(|mut send| async move {
            let result = unless_stopped(&stop, send.send_data(chunk)).await;
            let sent = sent(&mut send, result);
            (send, sent)
        });
        Ok(())
    }

    fn close_send(&mut self) {
        if std::mem::replace(&mut self.send_finished, true) {
            return;
        }
        let stop = self.stop_send.clone();
        self.then(|mut send| async move {
            let result = unless_stopped(&stop, send.finish()).await;
            let sent = sent(&mut send, result);
            (send, sent)
        });
    }

    /// Stops each side of the stream with `reset`'s code. An operation in
    /// flight on a side owns its half, so it is stopped and left to finish
    /// (at once) on a task of its own.
    fn reset(&mut self, reset: Reset) {
        let code = code(reset);
        self.done();
        match std::mem::replace(&mut self.receiving, Receiving::Gone) {
            Receiving::Body(mut recv) => recv.stop_sending(code),
            Receiving::Head(op) => {
                self.stop_head.set(code);
                rt::spawn(op).detach();
            }
            Receiving::Gone | Receiving::EarlyFailed(_) => {}
        }
        if reset == Reset::NoError && self.send_finished {
            return;
        }
        match std::mem::replace(&mut self.sending, Sending::Done) {
            Sending::Idle(mut send) => send.stop_stream(code),
            Sending::Busy(op) => {
                self.stop_send.set(code);
                rt::spawn(op).detach();
            }
            Sending::Done => {}
        }
    }

    fn poll_head(&mut self, cx: &mut Context<'_>, expired: bool) -> Poll<Result<Head, Status>> {
        if let Some(closed) = self.closed_now(cx) {
            return Poll::Ready(Err(closed));
        }
        self.drive_as_receiver(cx);
        if let Receiving::EarlyFailed(status) = &self.receiving {
            // A call sent in early data failed: once the handshake's outcome
            // is known, the failure, retryable if the server turned the
            // early data down.
            if let Some(early) = &self.http3.early {
                ready!(early.done.poll_set(cx));
                self.refused = !early.accepted.get();
            } // coverage: unreachable (the stream is gone)
            let status = status.clone();
            self.receiving = Receiving::Gone;
            return Poll::Ready(Err(status));
        }
        let Receiving::Head(op) = &mut self.receiving else {
            return Poll::Ready(Err(Status::cancelled("the call has ended")));
        };
        let (recv, response) = ready!(op.as_mut().poll(cx));
        match response {
            // coverage: unreachable (the call already ended)
            None => {
                self.receiving = Receiving::Gone;
                Poll::Ready(Err(Status::cancelled("the call has ended")))
            }
            Some(Ok(response)) => {
                self.receiving = Receiving::Body(Box::new(recv));
                #[cfg(compio_sim)]
                if let Some(status) = self.inject_fault(expired) {
                    return Poll::Ready(Err(status));
                }
                let (head, ()) = response.into_parts();
                // A response head with a status is the whole response
                // (Trailers-Only); one with messages never has one.
                let end_stream = head.headers.contains_key("grpc-status");
                Poll::Ready(Ok(Head {
                    status: head.status,
                    headers: head.headers,
                    end_stream,
                }))
            }
            Some(Err(error)) => {
                self.receiving = Receiving::Gone;
                let status = self.http3.status_of(&error, expired);
                if self.sent_early {
                    // It may have failed because the server turned the early
                    // data down: the handshake's outcome tells.
                    self.receiving = Receiving::EarlyFailed(status);
                    return self.poll_head(cx, expired);
                }
                Poll::Ready(Err(status))
            }
        }
    }

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
        expired: bool,
    ) -> Poll<Option<Result<Bytes, Status>>> {
        if let Some(closed) = self.closed_now(cx) {
            return Poll::Ready(Some(Err(closed)));
        }
        self.drive_as_receiver(cx);
        let Receiving::Body(recv) = &mut self.receiving else {
            return Poll::Ready(None);
        };
        if self.held >= self.http3.window {
            self.reader = Some(cx.waker().clone());
            return Poll::Pending;
        }
        match ready!(recv.poll_recv_data(cx)) {
            Ok(Some(mut data)) => {
                let data = data.copy_to_bytes(data.remaining());
                self.held += data.len();
                Poll::Ready(Some(Ok(data)))
            }
            Ok(None) => Poll::Ready(None),
            Err(error) => Poll::Ready(Some(Err(self.http3.status_of(&error, expired)))),
        }
    }

    fn poll_trailers(&mut self, cx: &mut Context<'_>) -> Poll<Option<HeaderMap>> {
        if self.closed_now(cx).is_some() {
            return Poll::Ready(None);
        }
        self.drive_as_receiver(cx);
        let Receiving::Body(recv) = &mut self.receiving else {
            return Poll::Ready(None);
        };
        Poll::Ready(match ready!(recv.poll_recv_trailers(cx)) {
            Ok(trailers) => trailers,
            // Trailers over the channel's limit: the call ends with why.
            // coverage: unreachable (an oversize trailer after headers were sent; real peers don't send one)
            Err(error @ StreamError::HeaderTooBig { .. }) => {
                let mut trailers = HeaderMap::new();
                let _ = too_big(&error).add_header(&mut trailers);
                Some(trailers)
            }
            Err(_) => None, // coverage: unreachable (an h3 error kind real peers don't send)
        })
    }

    fn release_capacity(&mut self, n: usize) {
        let blocked = self.held >= self.http3.window;
        self.held = self.held.saturating_sub(n);
        if blocked
            && self.held < self.http3.window
            && let Some(reader) = self.reader.take()
        {
            reader.wake();
        }
    }
}

use super::*;

/// One call's h2 stream, on the client.
pub(crate) struct H2Call {
    pub(super) http2: Rc<Http2>,
    /// Its slot in the connection's wakers.
    pub(super) id: u64,
    /// Let go (after a reset) once the connection is closed.
    pub(super) send: Option<SendStream<Chunk>>,
    pub(super) response: Response,
    pub(super) refused: bool,
    /// What `grpc.client.stream` injects when the response head arrives,
    /// under compio-sim.
    #[cfg(compio_sim)]
    pub(super) fault: Option<crate::rt::sim::fault::Fault>,
}

pub(super) enum Response {
    Head(ResponseFuture),
    Body(RecvStream),
    /// Let go once the connection is closed.
    Gone,
}

impl H2Call {
    pub(super) fn new(http2: Rc<Http2>, response: ResponseFuture, send: SendStream<Chunk>) -> Self {
        http2.calls.set(http2.calls.get() + 1);
        let id = http2.next_call.get();
        http2.next_call.set(id + 1);
        H2Call {
            http2,
            id,
            send: Some(send),
            response: Response::Head(response),
            refused: false,
            #[cfg(compio_sim)]
            fault: None,
        }
    }

    /// When the connection was closed on purpose: resets the stream with
    /// CANCEL and lets go of it, so h2 can send GOAWAY and close the
    /// connection, and gives the status the call ends with. Otherwise
    /// registers to be woken when it is.
    pub(super) fn closed_now(&mut self, cx: &mut Context<'_>) -> Option<Status> {
        if !self.http2.closing.get() {
            let mut wakers = self.http2.call_wakers.borrow_mut();
            match wakers.get_mut(&self.id) {
                Some(waker) if waker.will_wake(cx.waker()) => {}
                Some(waker) => waker.clone_from(cx.waker()),
                None => {
                    wakers.insert(self.id, cx.waker().clone());
                }
            }
            return None;
        }
        if let Some(mut send) = self.send.take() {
            send.send_reset(Reason::CANCEL);
        }
        self.response = Response::Gone;
        self.http2.closed.borrow().clone()
    }
}

#[cfg(compio_sim)]
impl H2Call {
    /// `grpc.client.stream`, as the response head arrives: the stream is
    /// reset as by the server (the server did see the call, so it is never
    /// taken as refused), or the connection is taken as told to go away.
    pub(super) fn inject_fault(&mut self) -> Option<Status> {
        use crate::rt::sim::fault::Fault;
        match self.fault.take()? {
            Fault::Reset(code) => {
                let reason = Reason::from(code);
                if let Some(mut send) = self.send.take() {
                    send.send_reset(reason);
                }
                self.response = Response::Gone;
                Some(self.http2.status_of(&h2::Error::from(reason), false))
            }
            Fault::GoAway => {
                self.http2.going_away.set(true);
                self.http2.ended.nudge();
                None
            }
            _ => None,
        }
    }
}

impl Drop for H2Call {
    fn drop(&mut self) {
        self.http2.call_wakers.borrow_mut().remove(&self.id);
        let calls = &self.http2.calls;
        calls.set(calls.get().saturating_sub(1));
        if calls.get() == 0 {
            // The subchannel's driver sees the connection idle: a
            // connection group closes idle extras.
            self.http2.ended.nudge();
        }
    }
}

pub(super) fn reason(reset: Reset) -> Reason {
    match reset {
        Reset::Cancel => Reason::CANCEL,
        Reset::NoError => Reason::NO_ERROR,
        Reset::ProtocolError => Reason::PROTOCOL_ERROR,
    }
}

impl CallStream for H2Call {
    fn poll_capacity(
        &mut self,
        cx: &mut Context<'_>,
        len: usize,
    ) -> Poll<Result<(), StreamClosed>> {
        if self.closed_now(cx).is_some() {
            return Poll::Ready(Err(StreamClosed));
        }
        let Some(send) = &mut self.send else {
            return Poll::Ready(Err(StreamClosed)); // coverage: unreachable (the send half is gone only after a close, which closed_now catches first)
        };
        send.reserve_capacity(len);
        while send.capacity() == 0 {
            match ready!(send.poll_capacity(cx)) {
                Some(Ok(_)) => {} // coverage: unreachable (invariant: h2's poll_capacity is Ready(Some(Ok)) only with capacity above zero (h2 send.rs poll_capacity), which the capacity() check just before ruled out, in the same task (#185))
                Some(Err(_)) | None => return Poll::Ready(Err(StreamClosed)),
            }
        }
        Poll::Ready(Ok(()))
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed> {
        let Some(send) = &mut self.send else {
            return Err(StreamClosed);
        };
        send.send_data(chunk, false).map_err(|_| StreamClosed)?;
        self.http2.note_sent();
        Ok(())
    }

    fn send_last_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed> {
        let Some(send) = &mut self.send else {
            return Err(StreamClosed);
        };
        // END_STREAM on the DATA frame that carries the chunk's end.
        send.send_data(chunk, true).map_err(|_| StreamClosed)?;
        self.http2.note_sent();
        Ok(())
    }

    fn close_send(&mut self) {
        if let Some(send) = &mut self.send {
            let _ = send.send_data(Chunk::end(), true);
        }
    }

    fn reset(&mut self, reset: Reset) {
        if let Some(send) = &mut self.send {
            send.send_reset(reason(reset));
        }
    }

    fn poll_head(&mut self, cx: &mut Context<'_>, expired: bool) -> Poll<Result<Head, Status>> {
        if let Some(status) = self.closed_now(cx) {
            return Poll::Ready(Err(status));
        }
        let Response::Head(response) = &mut self.response else {
            return Poll::Ready(Err(Status::internal("the response head was taken")));
        };
        match ready!(Pin::new(response).poll(cx)) {
            Ok(response) => {
                #[cfg(compio_sim)]
                if let Some(status) = self.inject_fault() {
                    return Poll::Ready(Err(status));
                }
                let (head, body) = response.into_parts();
                self.http2.note_alt_svc(&head.headers);
                let end_stream = body.is_end_stream();
                self.response = Response::Body(body);
                Poll::Ready(Ok(Head {
                    status: head.status,
                    headers: head.headers,
                    end_stream,
                }))
            }
            Err(error) => {
                // Refused, or past the GOAWAY's last stream: the server
                // never processed it.
                self.refused = self.http2.closed.borrow().is_none()
                    && (error.reason() == Some(Reason::REFUSED_STREAM)
                        || (error.is_go_away()
                            && error.is_remote()
                            && error.reason() == Some(Reason::NO_ERROR)));
                Poll::Ready(Err(self.http2.status_of(&error, expired)))
            }
        }
    }

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
        expired: bool,
    ) -> Poll<Option<Result<Bytes, Status>>> {
        if let Some(status) = self.closed_now(cx) {
            return Poll::Ready(Some(Err(status)));
        }
        let Response::Body(body) = &mut self.response else {
            return Poll::Ready(None);
        };
        let data = ready!(body.poll_data(cx));
        Poll::Ready(data.map(|data| data.map_err(|error| self.http2.status_of(&error, expired))))
    }

    fn poll_trailers(&mut self, cx: &mut Context<'_>) -> Poll<Option<HeaderMap>> {
        if self.closed_now(cx).is_some() {
            return Poll::Ready(None);
        }
        let Response::Body(body) = &mut self.response else {
            return Poll::Ready(None);
        };
        Poll::Ready(ready!(body.poll_trailers(cx)).ok().flatten())
    }

    fn release_capacity(&mut self, n: usize) {
        if let Response::Body(body) = &mut self.response {
            let _ = body.flow_control().release_capacity(n);
        }
    }

    fn refused(&self) -> bool {
        self.refused
    }

    fn closed(&self) -> Option<Status> {
        self.http2.closed.borrow().clone()
    }

    fn peer(&self) -> Peer {
        self.http2.peer.clone()
    }

    fn target(&self) -> Option<&Uri> {
        Some(&self.http2.target)
    }
}

use super::*;

impl ClientStream {
    /// The one message of a response that isn't a stream (a response with
    /// none, or more than one, fails `Internal`), with `decode` run on the
    /// message as soon as it arrives: one that fails to decode fails the
    /// call at once and resets the stream (RST_STREAM with CANCEL), as
    /// grpc-go's and tonic's clients do, without waiting for the end of
    /// the response. The caller gets the decode error even if the response
    /// had already ended with OK.
    pub(crate) async fn single_message_with<T>(
        &self,
        decode: impl FnOnce(Bytes) -> Result<T, Status>,
    ) -> Result<T, Status> {
        let Some(message) = self.message().await? else {
            // The call ended OK before it was told to expect one message.
            return Err(Status::internal(NO_MESSAGE));
        };
        let message = match decode(message) {
            Ok(message) => message,
            Err(status) => {
                return Err(self.abort(status));
            }
        };
        if self.message().await?.is_some() {
            let status = Status::internal(
                "received more than one response message for a call that expects one",
            );
            return Err(self.call.borrow_mut().abort(status, Reset::Cancel));
        }
        Ok(message)
    }

    /// Has compio-sim's RPC faults act on the request messages.
    #[cfg(compio_sim)]
    pub(crate) fn inject_faults(&self, faults: Option<crate::rt::sim::fault::MessageFaults>) {
        self.call.borrow_mut().faults = faults;
    }

    /// Has compio-sim's timing records follow the attempts.
    #[cfg(compio_sim)]
    pub(crate) fn inject_timing(&self, timing: crate::rt::sim::timing::CallTiming) {
        self.call.borrow_mut().timing = Some(timing);
    }

    /// compio-sim's RPC fault for the next request message, if a rule
    /// fires: it fails the call, or waits first.
    #[cfg(compio_sim)]
    pub(super) async fn message_fault(&self) -> Result<(), Status> {
        use crate::rt::sim::fault::Act;
        let act = {
            let call = self.call.borrow();
            if call.sending != Sending::Open {
                return Ok(());
            }
            call.faults.as_ref().and_then(|faults| faults.next())
        };
        // The site takes no other fault.
        if let Some(Act::Wait(Some(delay))) = act {
            crate::rt::sleep(delay).await;
        }
        if let Some(Act::Fail(status)) = act {
            return Err(self.call.borrow_mut().abort(status, Reset::Cancel));
        }
        Ok(())
    }

    /// Calls `on_end` with the call's final status once it is known: the
    /// status the caller gets, or `Cancelled` if the call is dropped first.
    /// Hooks run in the order they were set; one set after the end runs at
    /// once.
    pub(crate) fn on_end(&self, on_end: impl FnOnce(&Status) + 'static) {
        self.on_end_with_trailers(move |status, _| on_end(status));
    }

    /// As [`on_end`](Self::on_end), with the trailers if the response had
    /// any.
    pub(crate) fn on_end_with_trailers(
        &self,
        on_end: impl FnOnce(&Status, Option<&MetadataMap>) + 'static,
    ) {
        self.on_end_with_head(move |status, trailers, _| on_end(status, trailers));
    }

    /// As [`on_end_with_trailers`](Self::on_end_with_trailers), and whether a
    /// response head (headers, or a Trailers-Only response) arrived.
    pub(crate) fn on_end_with_head(
        &self,
        on_end: impl FnOnce(&Status, Option<&MetadataMap>, bool) + 'static,
    ) {
        let mut call = self.call.borrow_mut();
        match &call.status {
            Some(status) => on_end(status, call.trailers.as_ref(), call.received_head),
            None => call.hooks.push(Box::new(on_end)),
        }
    }

    /// Has `spans` see this call's events from now on, and its end.
    pub(crate) fn observe(&self, spans: ObservedSpans) {
        self.add_tap(Box::new(spans));
    }

    /// Has `tap` see this call's events from now on. It hears the server
    /// and the optional labels of the attempt in flight at once; on a call
    /// that has ended already, `tap` sees only its end, at once.
    pub(crate) fn add_tap(&self, tap: Box<dyn Tap>) {
        let mut call = self.call.borrow_mut();
        if let Some(status) = &call.status {
            tap.on_end(status, call.retry_stats);
            return;
        }
        // The attempt in flight was picked already: tell its server and its
        // labels now.
        if let Some(addr) = call.stream.peer().addr {
            tap.on_remote_addr(addr);
        }
        if let Some(labels) = call.stream.labels() {
            for (key, value) in labels.iter() {
                tap.on_optional_label(key, value);
            }
        }
        call.taps.push(tap);
    }

    /// The address of the server the call went to, when its connection has
    /// one (TCP and QUIC do; Unix sockets and in-process ones don't). After a
    /// transparent retry, the server of the retry.
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        self.call.borrow().stream.peer().addr
    }

    /// On TLS, the certificate chain the server presented, leaf first. After
    /// a transparent retry, the server of the retry's.
    #[cfg(feature = "tls")]
    pub fn peer_certs(
        &self,
    ) -> Option<std::sync::Arc<Vec<crate::transport::CertificateDer<'static>>>> {
        self.call.borrow().stream.peer().certs
    }

    /// Has `hook` see, and change, this call's request messages, response
    /// headers, response messages and final status from now on, after the hooks
    /// attached before it: see [`CallHook`]. A
    /// [`ClientInterceptor`](crate::service::ClientInterceptor) attaches one to
    /// the stream its `next` opens. On a call that has ended already, only
    /// [`on_end`](CallHook::on_end) runs, at once, with the final status (a
    /// change has no effect then).
    pub fn hook(&self, hook: impl CallHook) {
        let mut call = self.call.borrow_mut();
        if let Some(status) = &call.status {
            let mut late = Hooks::default();
            late.push(Box::new(hook));
            late.end(&mut status.clone());
            return;
        }
        call.call_hooks.push(Box::new(hook));
    }

    /// The call's deadline, if it has one.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// The response must hold exactly one message: if it ends OK with
    /// none, the call ends INTERNAL, which is also what its hooks, metrics
    /// and load reports see.
    pub(crate) fn expect_one_message(&self) {
        self.call.borrow_mut().expects_one = true;
    }

    /// Ends the call early with `status`, resetting the stream (RST_STREAM
    /// with CANCEL): for an error on the client's side, such as a request
    /// message that can't be encoded. Returns the error the caller gets:
    /// the call's final status, as its hooks left it, or `status` itself if
    /// the call had already ended OK.
    pub(crate) fn abort(&self, status: Status) -> Status {
        let ended = self.call.borrow_mut().abort(status.clone(), Reset::Cancel);
        if ended.code() == Code::Ok {
            status
        } else {
            ended
        }
    }

    /// The deadline passed: ends the call with `DeadlineExceeded`.
    pub(crate) fn expire(&self) -> Status {
        self.call
            .borrow_mut()
            .abort(deadline_exceeded(), Reset::Cancel)
    }

    /// Polls `f` until it is ready, failing on cancellation and at the
    /// deadline. The deadline's timer is made only if `f` has to wait.
    pub(super) async fn until<T>(
        &self,
        mut f: impl FnMut(&mut Call, &mut Context<'_>) -> Poll<Result<T, Status>>,
    ) -> Result<T, Status> {
        let mut timer: Option<Pin<Box<dyn Future<Output = ()>>>> = None;
        poll_fn(|cx| {
            {
                let mut call = self.call.borrow_mut();
                if let Some(status) = call.poll_cancel(cx) {
                    return Poll::Ready(Err(status));
                }
                if let Poll::Ready(result) = f(&mut call, cx) {
                    return Poll::Ready(result);
                }
            }
            if let Some(deadline) = self.deadline {
                let timer = timer.get_or_insert_with(|| Box::pin(rt::sleep_until(deadline)));
                if timer.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(Err(self.expire()));
                }
            }
            Poll::Pending
        })
        .await
    }
}

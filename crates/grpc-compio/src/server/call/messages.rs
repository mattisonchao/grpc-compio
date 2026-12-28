use super::*;

impl<S: ServerStream> CallState<S> {
    pub(crate) fn new(stream: S, content_type: HeaderValue, max_message_len: usize) -> Self {
        CallState {
            stream: Some(stream),
            inbound: Inbound {
                deframer: MessageDeframer::new(max_message_len),
                ended: false,
                held: 0,
                reader: None,
                budget: None,
                over_budget: None,
            },
            outbound: Outbound {
                head: Head::Pending,
                content_type,
                metadata: HeaderMap::new(),
                outbox: Outbox::default(),
                sender: None,
            },
            finished: false,
            failed: None,
            lost: false,
            left: None,
            observed: None,
            trace: None,
            hooks: Hooks::default(),
            headers_hooked: false,
            ended: None,
            #[cfg(compio_sim)]
            faults: None,
        }
    }

    /// Starts the call with what was read of its request for its router
    /// (`Route::ReadMessage`), if anything: as if it had just arrived, with
    /// only the window the read did not give back still held.
    pub(crate) fn preload(&mut self) {
        let Some(ahead) = self.stream_mut().take_read_ahead() else {
            return;
        };
        let read = ahead.len();
        for bytes in ahead.read {
            self.inbound.deframer.push(bytes);
        }
        self.inbound.held += read - ahead.released;
        self.inbound.ended = ahead.ended;
        if let Some(encoding) = ahead.encoding {
            self.inbound
                .deframer
                .set_decompressed(encoding, ahead.message);
        }
        // Counted on the budget as bytes that just arrived are.
        // coverage: unreachable (the first message is here whole, and a whole message always fits)
        if let Err(status) = self.inbound.account() {
            self.inbound.release();
            self.inbound.over_budget = Some(self.fail(status));
        }
    }

    /// Records the call's end on its span.
    pub(crate) fn trace(&mut self, trace: CallTrace) {
        self.trace = Some(trace);
    }

    /// Has compio-sim's RPC faults act on the request messages.
    #[cfg(compio_sim)]
    pub(crate) fn inject_faults(&mut self, faults: Option<crate::rt::sim::fault::MessageFaults>) {
        self.faults = faults;
    }

    /// Lets the server's observer follow the messages and the end.
    pub(crate) fn observe(&mut self, observed: Option<ObservedCall>) {
        self.observed = observed;
    }

    /// Counts the call's request bytes against its slot's memory budget.
    pub(crate) fn count_against(&mut self, budget: Budget) {
        self.inbound.budget = Some(budget);
    }

    /// Has `hook` see the call from now on, after the hooks attached before.
    /// On a call that has ended, only its `on_end` runs, at once, with the
    /// call's status.
    pub(crate) fn add_hook(&mut self, hook: Box<dyn crate::service::CallHook>) {
        if let Some(status) = &self.ended {
            let mut late = Hooks::default();
            late.push(hook);
            // Nothing more goes out: a change made here has no effect.
            late.end(&mut status.clone());
            return;
        }
        self.hooks.push(hook);
    }

    /// The first panic of one of the call's hooks, if one panicked.
    pub(crate) fn take_hook_panic(&mut self) -> Option<Box<dyn std::any::Any + Send>> {
        self.hooks.take_panic()
    }

    /// Runs the response-header hooks, once, on the metadata about to go
    /// out. `Err` if one panicked.
    pub(super) fn hook_headers(&mut self) -> Result<(), Status> {
        if self.hooks.is_empty() || std::mem::replace(&mut self.headers_hooked, true) {
            return Ok(());
        }
        let headers = std::mem::take(&mut self.outbound.metadata);
        let mut metadata = MetadataMap::from_headers(headers);
        let result = self.hooks.response_headers(&mut metadata);
        self.outbound.metadata = metadata.into_headers();
        result
    }

    // The handler's side.

    /// The next request message.
    pub(crate) fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Bytes>, Status>> {
        if let Some(left) = &self.left {
            return Poll::Ready(Err(left.clone()));
        }
        if self.finished {
            return Poll::Ready(Err(Status::cancelled("the call has ended")));
        }
        if let Some(status) = &self.inbound.over_budget {
            return Poll::Ready(Err(status.clone()));
        }
        let message = match self.inbound.deframer.take_message() {
            Err(status) => return Poll::Ready(Err(self.fail(status))),
            Ok(message) => message,
        };
        if message.is_some() {
            self.inbound.took();
        }
        // compio-sim's RPC faults: the message fails the call, or resets its
        // stream.
        #[cfg(compio_sim)]
        if message.is_some()
            && let Some(act) = self.faults.as_ref().and_then(|faults| faults.next())
        {
            use crate::rt::sim::fault::Act;
            // The site takes no other fault.
            if let Act::Reset(code) = act {
                self.stream_mut().reset(code);
                let status = Status::cancelled("the server reset the stream");
                return Poll::Ready(Err(self.fail(status)));
            }
            if let Act::Fail(status) = act {
                return Poll::Ready(Err(self.fail(status)));
            }
        }
        if message.is_none() && !self.inbound.ended {
            self.give_back(true);
            self.inbound.reader = Some(cx.waker().clone());
            return Poll::Pending;
        }
        if message.is_none() && self.inbound.deframer.buffered() > 0 {
            let status = Status::internal("the request ends in the middle of a message");
            return Poll::Ready(Err(self.fail(status)));
        }
        self.give_back(false);
        if let (Some(trace), Some(message)) = (&mut self.trace, &message) {
            let deframer = &self.inbound.deframer;
            let compressed = deframer.is_last_compressed();
            let size = MessageSize::new(Some(message.len()), deframer.last_wire_len(), compressed);
            trace.message_received(size);
        }
        if let Some(observed) = &self.observed {
            match &message {
                Some(message) => {
                    observed.received(message, self.inbound.deframer.last_wire_len());
                }
                None => observed.request_end(),
            }
        }
        // The observer saw the message as it arrived; the handler gets it
        // as the hooks leave it.
        let message = match message {
            Some(message) if !self.hooks.is_empty() => match self.hooks.request(message) {
                Ok(message) => Some(message),
                Err(status) => return Poll::Ready(Err(self.fail(status))),
            },
            message => message,
        };
        Poll::Ready(Ok(message))
    }

    /// Queues `message` once the outbox has room, compressing it first when
    /// it asks to be. A message after the call ended or failed is dropped
    /// quietly; one from a shielded handler whose caller is gone fails.
    pub(crate) fn poll_send(
        &mut self,
        cx: &mut Context<'_>,
        message: &mut Option<ToSend>,
    ) -> Poll<Result<(), Status>> {
        if let Some(left) = &self.left {
            *message = None;
            return Poll::Ready(Err(left.clone()));
        }
        if self.finished || self.failed.is_some() {
            *message = None;
            return Poll::Ready(Ok(()));
        }
        if self.outbound.outbox.is_full() {
            self.outbound.sender = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let Some(mut message) = message.take() else {
            return Poll::Ready(Ok(()));
        };
        if !self.hooks.is_empty() {
            // The headers go out with the first message, before it.
            let hooked = self.hook_headers().and_then(|()| match message {
                ToSend::Plain(plain) => self.hooks.response(plain).map(ToSend::Plain),
                ToSend::Compress(plain, encoding) => self
                    .hooks
                    .response(plain)
                    .map(|plain| ToSend::Compress(plain, encoding)),
                compressed @ ToSend::Compressed(_) => Ok(compressed),
            });
            message = match hooked {
                Ok(message) => message,
                Err(status) => return Poll::Ready(Err(self.fail(status))),
            };
        }
        // `seen` is the plain message, kept for the observer only (a
        // reference count, not a copy); `plain_len` its size, for the span.
        let mut plain_len = None;
        let (bytes, compressed, seen) = match message {
            ToSend::Plain(bytes) => {
                let seen = self.observed.as_ref().map(|_| bytes.clone());
                (bytes, false, seen)
            }
            ToSend::Compress(plain, encoding) => match compress(encoding, &plain) {
                Ok(packed) => {
                    plain_len = Some(plain.len());
                    (packed, true, self.observed.as_ref().map(|_| plain))
                }
                Err(status) => return Poll::Ready(Err(self.fail(status))), // coverage: unreachable (in-memory compression doesn't fail)
            },
            ToSend::Compressed(bytes) => (bytes, true, None),
        };
        let size = bytes.len();
        if let Err(status) = self.outbound.outbox.push(bytes, compressed) {
            return Poll::Ready(Err(self.fail(status))); // coverage: unreachable (the outbox refuses only a message over 4 GiB)
        }
        if let Some(trace) = &mut self.trace {
            let plain = plain_len.or_else(|| seen.as_ref().map(Bytes::len));
            trace.message_sent(MessageSize::new(plain, size, compressed));
        }
        if let Some(observed) = &self.observed {
            // The headers go out with the first message, before it.
            if self.outbound.head != Head::Sent {
                observed.response_headers(&mut self.outbound.metadata);
            }
            observed.sent(seen.as_deref(), size);
        }
        Poll::Ready(Ok(()))
    }

    /// Makes `status` the call's status unless one was set before; returns
    /// it either way.
    pub(crate) fn fail(&mut self, status: Status) -> Status {
        self.failed.get_or_insert_with(|| status.clone());
        status
    }

    /// The response headers go out before the first message is ready.
    pub(crate) fn request_headers(&mut self) {
        if self.outbound.head == Head::Pending {
            self.outbound.head = Head::Wanted;
        }
    }

    pub(crate) fn set_initial_metadata(&mut self, metadata: HeaderMap) {
        self.outbound.metadata = metadata;
    }

    /// Request bytes received and not taken yet.
    pub(crate) fn buffered(&self) -> usize {
        self.inbound.deframer.buffered()
    }

    /// The last request message taken arrived compressed.
    pub(crate) fn last_compressed(&self) -> bool {
        self.inbound.deframer.is_last_compressed()
    }

    /// The request ended and every message of it was taken.
    pub(crate) fn is_end_stream(&self) -> bool {
        self.inbound.ended && self.inbound.deframer.buffered() == 0
    }

    pub(crate) fn set_max_message_len(&mut self, len: usize) {
        self.inbound.deframer.set_max_len(len);
    }

    pub(crate) fn set_encoding(&mut self, encoding: Option<CompressionEncoding>) {
        self.inbound.deframer.set_encoding(encoding);
    }

    // The call task's side.
}

use super::*;

/// A `CallObserver` behind a pointer, so servers and channels aren't
/// generic over it.
pub(crate) trait DynObserver {
    fn start(&self, call: &CallInfo<'_>) -> Box<dyn DynSpan>;
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    fn overload(&self, event: OverloadEvent);
}

impl<O: CallObserver> DynObserver for O {
    fn start(&self, call: &CallInfo<'_>) -> Box<dyn DynSpan> {
        Box::new(self.on_start(call))
    }

    fn overload(&self, event: OverloadEvent) {
        self.on_overload(event);
    }
}

/// A `CallSpan` behind a pointer.
pub(crate) trait DynSpan {
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    fn received(&self, message: &[u8], size: usize);
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    fn sent(&self, message: Option<&[u8]>, size: usize);
    fn request_end(&self);
    fn response_headers(&self, metadata: &MetadataMap);
    fn cancel(&self);
    fn end(self: Box<Self>, status: &Status, elapsed: Duration);
    #[cfg(feature = "client")]
    fn client(&self) -> &dyn ClientSpan;
}

/// The client's view of a `CallSpan`: messages in the client's direction,
/// and the client-only events.
#[cfg(feature = "client")]
pub(crate) trait ClientSpan {
    fn request_message(&self, message: &[u8]);
    fn sent_bytes(&self, size: usize);
    fn response_message(&self, message: &[u8], size: usize);
    fn response_trailers(&self, trailers: &MetadataMap);
    fn optional_label(&self, key: &str, value: &str);
    fn remote_addr(&self, addr: SocketAddr);
    fn attempt_end(&self, status: &Status, transparent_retry: bool);
    fn retry_stats(&self, stats: crate::client::RetryStats);
}

#[cfg(feature = "client")]
impl<S: CallSpan> ClientSpan for S {
    fn request_message(&self, message: &[u8]) {
        self.on_request_message(message);
    }

    fn sent_bytes(&self, size: usize) {
        self.on_message_sent_bytes(size);
    }

    fn response_message(&self, message: &[u8], size: usize) {
        self.on_response_message(message);
        self.on_message_received_bytes(size);
    }

    fn response_trailers(&self, trailers: &MetadataMap) {
        self.on_response_trailers(trailers);
    }

    fn optional_label(&self, key: &str, value: &str) {
        self.on_optional_label(key, value);
    }

    fn remote_addr(&self, addr: SocketAddr) {
        self.on_remote_addr(addr);
    }

    fn attempt_end(&self, status: &Status, transparent_retry: bool) {
        self.on_attempt_end(status);
        if transparent_retry {
            self.on_transparent_retry();
        }
    }

    fn retry_stats(&self, stats: crate::client::RetryStats) {
        self.on_retry_stats(stats);
    }
}

impl<S: CallSpan> DynSpan for S {
    fn received(&self, message: &[u8], size: usize) {
        self.on_request_message(message);
        self.on_message_received_bytes(size);
    }

    fn sent(&self, message: Option<&[u8]>, size: usize) {
        if let Some(message) = message {
            self.on_response_message(message);
        }
        self.on_message_sent_bytes(size);
    }

    fn request_end(&self) {
        self.on_request_end();
    }

    fn response_headers(&self, metadata: &MetadataMap) {
        self.on_response_headers(metadata);
    }

    fn cancel(&self) {
        self.on_cancel();
    }

    fn end(self: Box<Self>, status: &Status, elapsed: Duration) {
        (*self).on_end(status, elapsed);
    }

    #[cfg(feature = "client")]
    fn client(&self) -> &dyn ClientSpan {
        self
    }
}

/// The spans of every observer of one call, in the order the observers
/// were added.
pub(crate) struct Spans(pub(crate) Vec<Box<dyn DynSpan>>);

impl Spans {
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub(super) fn received(&self, message: &[u8], size: usize) {
        self.0.iter().for_each(|s| s.received(message, size));
    }

    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub(super) fn sent(&self, message: Option<&[u8]>, size: usize) {
        self.0.iter().for_each(|s| s.sent(message, size));
    }

    pub(crate) fn request_end(&self) {
        self.0.iter().for_each(|s| s.request_end());
    }

    pub(crate) fn response_headers(&self, metadata: &MetadataMap) {
        self.0.iter().for_each(|s| s.response_headers(metadata));
    }

    pub(crate) fn cancel(&self) {
        self.0.iter().for_each(|s| s.cancel());
    }

    pub(crate) fn end(self, status: &Status, elapsed: Duration) {
        for span in self.0 {
            span.end(status, elapsed);
        }
    }

    /// Runs `event` on each span's client view.
    #[cfg(feature = "client")]
    pub(crate) fn each(&self, event: impl Fn(&dyn ClientSpan)) {
        for span in &self.0 {
            event(span.client());
        }
    }
}

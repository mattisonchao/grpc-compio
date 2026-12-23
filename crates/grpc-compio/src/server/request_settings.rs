//! How a service reads its request messages, as the server sees it before
//! the handler runs.

use crate::codec::{
    CompressionEncoding, DEFAULT_MAX_RECV_MESSAGE_SIZE, EnabledCompressionEncodings,
};

/// How a [`Service`](super::Service) reads its request messages: the
/// largest one it takes, and the encodings it accepts.
///
/// The server reads a call's first message before its handler runs when
/// the server's router asks for it
/// ([`Route::ReadMessage`](crate::routing::Route::ReadMessage)), and then
/// checks it as the handler would, with the service's
/// [`request_settings`](super::Service::request_settings). The default
/// matches [`Grpc::new`](super::Grpc::new): 4 MiB, and no compression.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct RequestSettings {
    max_decoding_message_size: usize,
    accept_compression_encodings: EnabledCompressionEncodings,
}

impl Default for RequestSettings {
    fn default() -> Self {
        RequestSettings {
            max_decoding_message_size: DEFAULT_MAX_RECV_MESSAGE_SIZE,
            accept_compression_encodings: EnabledCompressionEncodings::default(),
        }
    }
}

impl RequestSettings {
    /// The defaults: messages of up to 4 MiB, none compressed.
    pub fn new() -> Self {
        RequestSettings::default()
    }

    /// The largest request message, after decompression, that the service
    /// takes; `None` is the default, 4 MiB.
    #[must_use]
    pub fn max_decoding_message_size(mut self, limit: impl Into<Option<usize>>) -> Self {
        self.max_decoding_message_size = limit.into().unwrap_or(DEFAULT_MAX_RECV_MESSAGE_SIZE);
        self
    }

    /// Accepts requests compressed with `encoding`.
    #[must_use]
    pub fn accept_compressed(mut self, encoding: CompressionEncoding) -> Self {
        self.accept_compression_encodings.enable(encoding);
        self
    }

    /// Accepts requests in every encoding of `encodings`, as
    /// [`Grpc::accept_compressed_encodings`](super::Grpc::accept_compressed_encodings)
    /// does: what generated servers pass from their builder options.
    #[must_use]
    pub fn accept_compressed_encodings(mut self, encodings: EnabledCompressionEncodings) -> Self {
        for &encoding in CompressionEncoding::ENCODINGS {
            if encodings.is_enabled(encoding) {
                self.accept_compression_encodings.enable(encoding);
            }
        }
        self
    }

    /// The largest request message taken.
    pub(crate) fn max_len(&self) -> usize {
        self.max_decoding_message_size
    }

    /// The encodings accepted.
    pub(crate) fn accepted(&self) -> EnabledCompressionEncodings {
        self.accept_compression_encodings
    }
}

#[cfg(test)]
mod tests;

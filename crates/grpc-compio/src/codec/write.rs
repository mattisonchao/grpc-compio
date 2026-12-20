//! Per-message write options: a message sent uncompressed in a call that
//! compresses, and the last message of a stream, which ends it.
//!
//! Options ride on the message itself: a stream sends [`Outgoing`] items,
//! a message with its [`WriteOptions`], and every message type converts
//! into one with the defaults. So a request or response stream can be
//! plain messages, messages with options, or both, through any wrapping or
//! boxing.

use crate::Status;

/// How one message is sent, as gRPC C++'s `WriteOptions`.
///
/// ```
/// use grpc_compio::codec::WriteOptions;
///
/// let options = WriteOptions::new().compression(false).last_message(true);
/// assert!(!options.is_compression_enabled() && options.is_last_message());
/// assert_eq!(WriteOptions::default(), WriteOptions::new());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct WriteOptions {
    compression: bool,
    last_message: bool,
}

impl WriteOptions {
    /// The defaults: the message is compressed when the call compresses,
    /// and more may follow.
    pub const fn new() -> Self {
        WriteOptions {
            compression: true,
            last_message: false,
        }
    }

    /// Whether the message may be compressed (the default: `true`). With
    /// `false` it goes uncompressed, with the compressed flag off, even
    /// when the call compresses its messages: for data that doesn't
    /// compress, or must not be (as C++'s `set_no_compression`).
    #[must_use]
    pub const fn compression(mut self, enabled: bool) -> Self {
        self.compression = enabled;
        self
    }

    /// Makes the message the stream's last: nothing after it is read from
    /// the stream. A client's request ends with it, the end of the stream
    /// riding on the message's last DATA frame; a server's call ends after
    /// it with OK, the message going out with the trailers. As C++'s
    /// `WriteLast` and `set_last_message`. Off by default.
    #[must_use]
    pub const fn last_message(mut self, last: bool) -> Self {
        self.last_message = last;
        self
    }

    /// Whether the message may be compressed (when the call compresses).
    pub const fn is_compression_enabled(&self) -> bool {
        self.compression
    }

    /// Whether the message is the stream's last.
    pub const fn is_last_message(&self) -> bool {
        self.last_message
    }
}

impl Default for WriteOptions {
    fn default() -> Self {
        Self::new()
    }
}

/// A message to send, with its [`WriteOptions`]: the item of a request
/// stream, or (in a `Result`) of a response stream, that needs options.
///
/// Any `T` converts into `Outgoing<T>` with the default options, so
/// streams of plain messages need nothing; a stream may mix both by
/// mapping its messages with `Outgoing::from`.
///
/// ```
/// use futures_util::stream;
/// use grpc_compio::codec::{Outgoing, WriteOptions};
///
/// // A client's request stream: the first message plain, the second the
/// // last.
/// let requests = stream::iter([
///     Outgoing::new("raw bytes", WriteOptions::new().compression(false)),
///     Outgoing::new("bye", WriteOptions::new().last_message(true)),
/// ]);
///
/// // A server's response stream.
/// let responses = stream::iter([Ok::<_, grpc_compio::Status>(Outgoing::new(
///     "done",
///     WriteOptions::new().last_message(true),
/// ))]);
///
/// let plain: Outgoing<&str> = "hello".into();
/// assert_eq!(plain.options(), WriteOptions::new());
/// # let _ = (requests, responses);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outgoing<T> {
    message: T,
    options: WriteOptions,
}

impl<T> Outgoing<T> {
    /// `message`, sent with `options`.
    pub const fn new(message: T, options: WriteOptions) -> Self {
        Outgoing { message, options }
    }

    /// The message.
    pub fn message(&self) -> &T {
        &self.message
    }

    /// How it is sent.
    pub fn options(&self) -> WriteOptions {
        self.options
    }

    /// The message and its options.
    pub fn into_parts(self) -> (T, WriteOptions) {
        (self.message, self.options)
    }
}

impl<T> From<T> for Outgoing<T> {
    fn from(message: T) -> Self {
        Outgoing::new(message, WriteOptions::new())
    }
}

/// An item of a server's response stream: `Result<M, Status>`, or
/// `Result<Outgoing<M>, Status>` for a message with options. Implemented
/// for every `Result<X, Status>` whose `X` converts into `Outgoing<M>`;
/// generated services bound their response streams' items by it.
pub trait ResponseItem<M>: sealed::Sealed {
    /// The message with its options, or the status that ends the call.
    fn into_outgoing(self) -> Result<Outgoing<M>, Status>;
}

impl<M, X: Into<Outgoing<M>>> ResponseItem<M> for Result<X, Status> {
    fn into_outgoing(self) -> Result<Outgoing<M>, Status> {
        self.map(Into::into)
    }
}

mod sealed {
    pub trait Sealed {}

    impl<X> Sealed for Result<X, crate::Status> {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_converts_with_the_defaults() {
        let outgoing: Outgoing<u32> = 7.into();
        assert_eq!(outgoing.into_parts(), (7, WriteOptions::new()));
    }

    #[test]
    fn response_items_carry_their_options() {
        let last = WriteOptions::new().last_message(true);
        let with: Result<Outgoing<u32>, Status> = Ok(Outgoing::new(1, last));
        assert_eq!(with.into_outgoing().unwrap().into_parts(), (1, last));
        let plain: Result<u32, Status> = Ok(2);
        assert_eq!(
            ResponseItem::<u32>::into_outgoing(plain)
                .unwrap()
                .into_parts(),
            (2, WriteOptions::new())
        );
        let err: Result<u32, Status> = Err(Status::aborted("stop"));
        assert!(ResponseItem::<u32>::into_outgoing(err).is_err());
    }
}

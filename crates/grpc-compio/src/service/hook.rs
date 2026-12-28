//! Call hooks: sync code that one call runs on each of its messages, on its
//! response headers and at its end, and may change them.

use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};

use bytes::Bytes;

use crate::Status;
use crate::metadata::MetadataMap;

/// What a call whose handler (or an interceptor or hook) panicked ends with, as
/// gRPC C++ answers it.
pub(crate) const HANDLER_PANICKED: &str = "Unexpected error in RPC handling";

/// Sees, and may change, the messages, response headers and final status of one
/// call. An [`Interceptor`](super::Interceptor) attaches one to a server call
/// with [`Call::hook`](crate::server::Call::hook), and a
/// [`ClientInterceptor`](super::ClientInterceptor) to a client call with
/// [`ClientStream::hook`](crate::client::ClientStream::hook).
///
/// The hooks are sync and run inline with the call: one costs no future and
/// no allocation per message. Messages are the serialized bytes, without
/// the gRPC prefix and before compression (or after decompression), so the
/// same hook works on any method; decode them with the method's types (from
/// the call's path) to see fields.
///
/// Names follow the call, not the side: requests go from client to server,
/// responses back. Every hook has a default that changes nothing.
///
/// With several hooks on one call, requests pass them in the order they were
/// attached (outer interceptors first), and responses, response headers and the
/// end in the opposite order.
///
/// An `Err` from a message hook ends the call with that status. A hook that
/// panics ends the call `Unknown`, as a panicking handler does; the panic
/// is logged and never reaches the connection or the slot.
///
/// Messages a caller compressed itself
/// ([`Responses::send_compressed_message`](crate::server::Responses::send_compressed_message),
/// [`ClientStream::send_compressed_message`](crate::client::ClientStream::send_compressed_message))
/// don't pass `on_response` or `on_request`: their plain bytes are never
/// known.
/// A message sent with
/// [`WriteOptions::compression(false)`](crate::codec::WriteOptions::compression)
/// passes them as any other, and goes out uncompressed.
///
/// ```
/// use bytes::Bytes;
/// use grpc_compio::Status;
/// use grpc_compio::metadata::MetadataMap;
/// use grpc_compio::service::CallHook;
///
/// /// Refuses request messages over 1 KiB and tags the response.
/// struct SmallRequests;
///
/// impl CallHook for SmallRequests {
///     fn on_request(&self, message: Bytes) -> Result<Bytes, Status> {
///         if message.len() > 1024 {
///             return Err(Status::invalid_argument("request message too large"));
///         }
///         Ok(message)
///     }
///
///     fn on_response_headers(&self, metadata: &mut MetadataMap) {
///         metadata.insert("x-checked", "1".parse().unwrap());
///     }
/// }
/// ```
pub trait CallHook: 'static {
    /// A request message: the server just read it, or the client is about
    /// to send it. Returns the message the call goes on with.
    fn on_request(&self, message: Bytes) -> Result<Bytes, Status> {
        Ok(message)
    }

    /// A response message: the server is about to send it, or the client
    /// just read it. Returns the message the call goes on with.
    fn on_response(&self, message: Bytes) -> Result<Bytes, Status> {
        Ok(message)
    }

    /// The response headers, once settled: the server is about to send them
    /// (with the first message, or alone), or the client just read them.
    /// Not called for a response that is only a status (Trailers-Only).
    fn on_response_headers(&self, metadata: &mut MetadataMap) {
        let _ = metadata;
    }

    /// The call ends with `status`. Called exactly once per call, on every
    /// path: the handler's status, a failed read or send, the deadline, a
    /// panic (`Unknown`), the client resetting the call, the connection
    /// breaking, or (on the client) the caller dropping the call
    /// (`Cancelled`).
    ///
    /// A change to `status` is what the server sends and what the client's
    /// caller gets, except when nothing more goes out (a reset, a broken
    /// connection or a dropped call).
    fn on_end(&self, status: &mut Status) {
        let _ = status;
    }
}

/// The hooks of one call, run in their order, with their panics caught.
#[derive(Default)]
pub(crate) struct Hooks {
    list: Vec<Box<dyn CallHook>>,
    /// The first panic of a hook, for a server that propagates panics.
    panic: Option<Box<dyn Any + Send>>,
    ended: bool,
}

impl Hooks {
    pub(crate) fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    pub(crate) fn push(&mut self, hook: Box<dyn CallHook>) {
        self.list.push(hook);
    }

    /// Runs the request hooks on `message`, outer first.
    pub(crate) fn request(&mut self, mut message: Bytes) -> Result<Bytes, Status> {
        for i in 0..self.list.len() {
            let hook = &self.list[i];
            message = guard(&mut self.panic, || hook.on_request(message))??;
        }
        Ok(message)
    }

    /// Runs the response hooks on `message`, inner first.
    pub(crate) fn response(&mut self, mut message: Bytes) -> Result<Bytes, Status> {
        for i in (0..self.list.len()).rev() {
            let hook = &self.list[i];
            message = guard(&mut self.panic, || hook.on_response(message))??;
        }
        Ok(message)
    }

    /// Runs the response-header hooks, inner first. `Err` if one panicked.
    pub(crate) fn response_headers(&mut self, metadata: &mut MetadataMap) -> Result<(), Status> {
        let mut result = Ok(());
        for i in (0..self.list.len()).rev() {
            let hook = &self.list[i];
            if let Err(status) = guard(&mut self.panic, || hook.on_response_headers(metadata)) {
                result = Err(status);
            }
        }
        result
    }

    /// Runs the end hooks once, inner first. A hook that panics makes the
    /// status `Unknown`.
    pub(crate) fn end(&mut self, status: &mut Status) {
        if std::mem::replace(&mut self.ended, true) {
            return;
        }
        for i in (0..self.list.len()).rev() {
            let hook = &self.list[i];
            if let Err(panicked) = guard(&mut self.panic, || hook.on_end(status)) {
                *status = panicked;
            }
        }
    }

    /// The first panic of a hook, if one panicked.
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub(crate) fn take_panic(&mut self) -> Option<Box<dyn Any + Send>> {
        self.panic.take()
    }
}

impl Drop for Hooks {
    /// A call dropped before it ended (its task stopped) still ends its
    /// hooks.
    fn drop(&mut self) {
        if !self.ended && !self.list.is_empty() {
            self.end(&mut Status::cancelled("the call was dropped"));
        }
    }
}

/// Runs `f`, turning a panic into `Unknown` and keeping the first payload.
fn guard<T>(slot: &mut Option<Box<dyn Any + Send>>, f: impl FnOnce() -> T) -> Result<T, Status> {
    catch_unwind(AssertUnwindSafe(f)).map_err(|payload| {
        tracing::error!(
            panic = panic_message(payload.as_ref()),
            "a call hook panicked; the call ends UNKNOWN",
        );
        slot.get_or_insert(payload);
        Status::unknown(HANDLER_PANICKED)
    })
}

/// The message of a panic payload, when it has one.
pub(crate) fn panic_message(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("(not a string)")
}

#[cfg(test)]
mod tests;

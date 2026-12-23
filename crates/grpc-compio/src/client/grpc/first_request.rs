//! The request message a call carries for routers that read it.

use crate::Request;
use crate::codec::ToSend;

/// A call's one request message, encoded and not compressed, in its
/// extensions: what a slot-aware channel's router reads when it routes
/// calls by their message ([`Route::ReadMessage`](crate::routing::Route::ReadMessage)).
#[derive(Debug, Clone)]
pub(crate) struct FirstRequest(pub(crate) bytes::Bytes);

/// `request`, carrying its one message `message` as a [`FirstRequest`]: a
/// shared copy of the bytes, never compressed ones.
pub(super) fn with_first_request(mut request: Request<()>, message: &ToSend) -> Request<()> {
    let plain = match message {
        ToSend::Plain(plain) | ToSend::Compress(plain, _) => plain,
        // coverage: unreachable (`Sender::encode` never compresses itself)
        ToSend::Compressed(_) => return request,
    };
    request.extensions_mut().insert(FirstRequest(plain.clone()));
    request
}

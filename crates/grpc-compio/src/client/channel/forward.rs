//! Streams for calls a server forwards to another server (the server's
//! `RemoteCalls::Forward`): the request head goes out as it came, and the
//! server relays both bodies itself, so nothing here frames, retries or
//! buffers a message.

use super::*;
use crate::client::Channel;

/// A forwarded call's stream, open on one of the channel's connections,
/// and what to keep while it is used.
pub(crate) struct Forwarded {
    pub(crate) stream: Box<dyn CallStream>,
    pub(crate) hold: ForwardHold,
}

/// Keeps the channel active, and the call counted on the connection its
/// picker chose, until dropped.
pub(crate) struct ForwardHold {
    _active: ActiveCall,
    _tracker: CallTracker,
}

impl Channel {
    /// Opens a stream for a call another server forwards: `head`, with its
    /// method, path and metadata as is, on a connection the channel's
    /// picker chooses. Its `grpc-timeout` becomes the time left until
    /// `deadline`. It waits for a connection while the channel connects,
    /// not past `deadline`; a channel that can't connect fails it
    /// `Unavailable`.
    pub(crate) async fn open_forwarded(
        &self,
        head: Request<()>,
        deadline: Option<Instant>,
    ) -> Result<Forwarded, Status> {
        self.shared.open_forwarded(head, deadline).await
    }
}

impl ChannelShared {
    async fn open_forwarded(
        self: &Rc<Self>,
        mut head: Request<()>,
        deadline: Option<Instant>,
    ) -> Result<Forwarded, Status> {
        if self.shut.get() {
            return Err(shut_down());
        }
        let active = self.activity.call_started();
        let open = async {
            let metadata = MetadataMap::from_headers(head.headers().clone());
            let extensions = http::Extensions::new();
            let path = head.uri().path().to_owned();
            let info = PickInfo::new(&path, &metadata, &extensions);
            let mut chosen = self.pick(Some(&info), false).await?;
            *head.uri_mut() = attempt_uri(head.uri(), None, &chosen)?;
            send_time_left(head.headers_mut(), deadline)?;
            let labels = std::mem::take(&mut chosen.labels);
            let stream = chosen.transport.clone().open(head).await?;
            let stream = Labeled::wrap(stream, labels, chosen.socket.clone());
            Ok((stream, chosen.tracker))
        };
        let (stream, tracker) = bounded(deadline, None, open).await?;
        let hold = ForwardHold {
            _active: active,
            _tracker: tracker,
        };
        Ok(Forwarded { stream, hold })
    }
}

#[cfg(test)]
mod tests;

//! A channel whose calls follow redirects: a slot-aware channel's
//! connections (see [`redirect`](crate::client::redirect)).

use super::*;
use crate::client::redirect::{AttemptHead, Following, Redirecting};
use crate::routing::remote::{OPT_IN, OPT_IN_YES};

impl ChannelShared {
    /// Makes the channel's calls say they follow redirects, and follow
    /// them through `follow`.
    pub(crate) fn follow_redirects(&self, follow: Following) {
        *self.follow.borrow_mut() = Some(follow);
    }

    /// For a channel that follows redirects: where its calls follow them,
    /// after adding the request header that says so to `metadata`.
    pub(super) fn follows_redirects(&self, metadata: &mut MetadataMap) -> Option<Following> {
        let follow = self.follow.borrow().clone()?;
        if follow
            .follow
            .upgrade()
            .is_none_or(|follow| follow.max_redirects() == 0)
        {
            return None;
        }
        metadata.insert(
            OPT_IN,
            crate::metadata::MetadataValue::from_static(OPT_IN_YES),
        );
        Some(follow)
    }

    /// What a call's attempts share to follow redirects through `follow`.
    pub(super) fn redirected_call(
        &self,
        follow: Option<Following>,
        path: &str,
        extensions: &Rc<http::Extensions>,
        deadline: Option<Instant>,
    ) -> Option<Rc<RedirectedCall>> {
        let follow = follow?;
        Some(Rc::new(RedirectedCall {
            path: path.into(),
            extensions: extensions.clone(),
            deadline,
            follow: follow.follow,
            server: follow.server,
            buffer_limit: self.per_call_buffer,
        }))
    }
}

/// `stream`, opened with `uri` and `headers`, following redirects when its
/// call does.
pub(super) fn follow_redirects(
    stream: Box<dyn CallStream>,
    call: Option<&Rc<RedirectedCall>>,
    uri: &Uri,
    headers: &HeaderMap,
) -> Box<dyn CallStream> {
    match call {
        None => stream,
        Some(call) => {
            let head = AttemptHead {
                uri: uri.clone(),
                headers: headers.clone(),
            };
            Redirecting::wrap(stream, call.clone(), head)
        }
    }
}

impl super::super::Channel {
    /// Opens an attempt of a redirected call on this channel: `head` as
    /// the call's first attempt was opened, at once or failing, with no
    /// wait for a ready connection. The stream follows no redirects of its
    /// own: the redirected attempt's does.
    pub(crate) fn open_redirected(&self, call: &RedirectedCall, head: Request<()>) -> OpenFuture {
        let retry = Retry {
            channel: self.shared.clone(),
            path: call.path.clone(),
            wait_for_ready: false,
            extensions: call.extensions.clone(),
            filters: None,
            deadline: call.deadline,
            redirects: None,
        };
        retry.reopen(head)
    }
}

impl super::super::Channel {
    /// See [`ChannelShared::follow_redirects`].
    pub(crate) fn follow_redirects(&self, follow: Following) {
        self.shared.follow_redirects(follow);
    }
}

/// In a call's extensions: the call doesn't wait for a ready connection,
/// whatever it or its config ask, because the slot-aware channel making it
/// has another server to try.
#[derive(Debug, Clone, Copy)]
pub(crate) struct NoWaitForReady;

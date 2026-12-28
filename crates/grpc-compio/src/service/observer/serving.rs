use super::*;

/// A server's observer and its channelz hook, if it has them.
#[cfg(feature = "server")]
#[derive(Clone, Default)]
pub(crate) struct Observer {
    pub(super) user: Vec<Rc<dyn DynObserver>>,
    pub(super) channelz: Option<ChannelzHook>,
}

/// Where a server reports to channelz: the registry, and once serving, its
/// node on this slot.
#[cfg(feature = "server")]
#[derive(Clone)]
pub(super) struct ChannelzHook {
    pub(super) channelz: Channelz,
    pub(super) serving: Option<Rc<Serving>>,
}

#[cfg(feature = "server")]
pub(super) struct Serving {
    pub(super) server: ServerNode,
    pub(super) _listener: SocketNode,
}

#[cfg(feature = "server")]
impl fmt::Debug for Observer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Observer")
            .field("user", &self.user.len())
            .field("channelz", &self.channelz.is_some())
            .finish()
    }
}

#[cfg(feature = "server")]
impl Observer {
    /// Has `observer` see every call too, after the ones added before it.
    pub(crate) fn add(&mut self, observer: impl CallObserver) {
        self.user.push(Rc::new(observer));
    }

    /// Reports the server's calls and connections to `channelz`.
    pub(crate) fn set_channelz(&mut self, channelz: &Channelz) {
        self.channelz = Some(ChannelzHook {
            channelz: channelz.clone(),
            serving: None,
        });
    }

    /// The server starts serving on this slot, listening on `local`:
    /// registers it with channelz, if on.
    pub(crate) fn serve(&mut self, local: Option<SocketAddr>) {
        if let Some(hook) = &mut self.channelz {
            let name = local.map(|local| local.to_string()).unwrap_or_default();
            let server = hook.channelz.server(name);
            let listener = server.listen_socket(local);
            hook.serving = Some(Rc::new(Serving {
                server,
                _listener: listener,
            }));
        }
    }

    /// Tells the observer, if any, what overload protection did.
    pub(crate) fn overload(&self, event: OverloadEvent) {
        for observer in &self.user {
            observer.overload(event);
        }
    }

    /// A connection was accepted: registers it with channelz, if on. Keep
    /// the node while the connection lives.
    pub(crate) fn open_socket(
        &self,
        local: Option<SocketAddr>,
        remote: Option<SocketAddr>,
    ) -> Option<SocketNode> {
        let serving = self.channelz.as_ref()?.serving.as_ref()?;
        Some(serving.server.socket(local, remote))
    }

    /// Starts following the call of `head`, arrived on `socket`, if there
    /// is an observer or channelz.
    pub(crate) fn start(
        &self,
        head: &mut http::request::Parts,
        call_type: Option<CallType>,
        deadline: Option<Instant>,
        socket: Option<&Rc<SocketCounters>>,
    ) -> Option<ObservedCall> {
        let serving = self
            .channelz
            .as_ref()
            .and_then(|hook| hook.serving.as_ref());
        if self.user.is_empty() && serving.is_none() {
            return None;
        }
        // From when the request head arrived, as the deadline: a call that
        // runs to its deadline lasts at least its timeout, however long it
        // took to get here (routing, a hand-off to another slot).
        let start = head
            .extensions
            .get::<CallArrived>()
            .map_or_else(rt::now, |arrived| arrived.at);
        let tally = serving.map(|serving| {
            let calls = serving.server.calls_rc().clone();
            calls.call_started_at(start);
            let socket = socket.cloned();
            if let Some(socket) = &socket {
                socket.remote_stream_started_at(start);
            }
            Tally { calls, socket }
        });
        let span = (!self.user.is_empty()).then(|| {
            let metadata = MetadataMap::from_headers(std::mem::take(&mut head.headers));
            let info = CallInfo {
                path: head.uri.path(),
                authority: head.uri.authority().map(|a| a.as_str()),
                metadata: &metadata,
                remote_addr: head
                    .extensions
                    .get::<ConnectInfo>()
                    .and_then(|info| info.remote),
                call_type,
                deadline,
                handed_off: head
                    .extensions
                    .get::<CallArrived>()
                    .is_some_and(|arrived| arrived.handed_off),
                client: false,
                telemetry_label: None,
            };
            let spans = self.user.iter().map(|o| o.start(&info)).collect();
            head.headers = metadata.into_headers();
            Spans(spans)
        });
        Some(ObservedCall {
            span,
            start,
            tally,
            request_ended: Cell::new(false),
            headers_seen: Cell::new(false),
        })
    }
}

/// The channelz counters a call bumps.
#[cfg(feature = "server")]
pub(super) struct Tally {
    pub(super) calls: Rc<CallCounters>,
    pub(super) socket: Option<Rc<SocketCounters>>,
}

/// A call an observer or channelz follows. Ends it exactly once: with
/// `end`, or as `Cancelled` when dropped before that.
#[cfg(feature = "server")]
pub(crate) struct ObservedCall {
    pub(super) span: Option<Spans>,
    pub(super) start: Instant,
    pub(super) tally: Option<Tally>,
    pub(super) request_ended: Cell<bool>,
    pub(super) headers_seen: Cell<bool>,
}

#[cfg(feature = "server")]
impl ObservedCall {
    /// The handler took `message` (decompressed), which was `size` bytes on
    /// the wire.
    pub(crate) fn received(&self, message: &[u8], size: usize) {
        if let Some(span) = &self.span {
            span.received(message, size);
        }
        if let Some(socket) = self.tally.as_ref().and_then(|t| t.socket.as_ref()) {
            socket.message_received();
        }
    }

    /// A response message of `size` bytes on the wire went out; `message`
    /// is its plain bytes when the server has them.
    pub(crate) fn sent(&self, message: Option<&[u8]>, size: usize) {
        if let Some(span) = &self.span {
            span.sent(message, size);
        }
        if let Some(socket) = self.tally.as_ref().and_then(|t| t.socket.as_ref()) {
            socket.message_sent();
        }
    }

    /// The handler read the end of the request; only the first time counts.
    pub(crate) fn request_end(&self) {
        if let Some(span) = &self.span
            && !self.request_ended.replace(true)
        {
            span.request_end();
        }
    }

    /// The response headers are settled, with `metadata`: they go out now,
    /// or with the message being queued. Only the first time counts.
    pub(crate) fn response_headers(&self, metadata: &mut http::HeaderMap) {
        if let Some(span) = &self.span
            && !self.headers_seen.replace(true)
        {
            let seen = MetadataMap::from_headers(std::mem::take(metadata));
            span.response_headers(&seen);
            *metadata = seen.into_headers();
        }
    }

    pub(crate) fn end(mut self, status: &Status) {
        self.end_with(status);
    }

    /// The client is gone: the call ends `status` (`Cancelled`).
    pub(crate) fn end_cancelled(mut self, status: &Status) {
        if let Some(span) = &self.span {
            span.cancel();
        }
        self.end_with(status);
    }

    pub(super) fn end_with(&mut self, status: &Status) {
        if let Some(tally) = self.tally.take() {
            let ok = status.code() == Code::Ok;
            tally.calls.call_ended(ok);
            if let Some(socket) = tally.socket {
                socket.stream_ended(ok);
            }
        }
        if let Some(span) = self.span.take() {
            span.end(status, rt::now().saturating_duration_since(self.start));
        }
    }
}

#[cfg(feature = "server")]
impl Drop for ObservedCall {
    fn drop(&mut self) {
        if self.span.is_some() || self.tally.is_some() {
            self.end_with(&Status::cancelled("the call was dropped"));
        }
    }
}

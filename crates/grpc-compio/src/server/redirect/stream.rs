use std::cell::Cell;

use super::*;

/// A call's stream whose response names the slot that owns the call's key:
/// `compio-owner-slot` in its first header block, which is the
/// Trailers-Only block when the call ends at once. The handler's own
/// response metadata is untouched; trailers that follow headers get
/// nothing.
///
/// A call handed here from the slot that accepted it ([`handed`]) wakes
/// that slot for its response's last frame, for the drop of its stream, and
/// as it ends (`Ended`, which holds the call open on its connection there).
/// The end came with the call's task, after its own work that follows the
/// response (its trace, its observer), and often found that slot asleep
/// again. So the last frame (trailers, a Trailers-Only block or a reset)
/// drops the stream and ends the call right after it: the three wakes come
/// within a microsecond, and that slot's wake gate takes them as one. A
/// shielded call ([`shield`]) ends with its task, as before: its handler
/// may run on after the last frame, and holds its place on the connection
/// until it ends.
///
/// [`handed`]: Hinted::handed
/// [`shield`]: ServerStream::shield
pub(crate) struct Hinted<S> {
    pub(crate) inner: S,
    /// The owner slot, until the first header block is out.
    pub(crate) hint: Option<SlotId>,
    /// For a call handed here: what its last frame ends.
    handed: Option<Handed<S>>,
}

/// What a handed call's last frame ends, besides its response.
struct Handed<S> {
    /// The call's end, shared with its task.
    end: HandedEnd,
    /// The call is shielded: its task ends it.
    shielded: bool,
    /// What takes the place of the call's stream, which its last frame
    /// drops.
    closed: fn() -> S,
}

impl<S> Hinted<S> {
    pub(crate) fn new(inner: S, hint: Option<SlotId>) -> Self {
        Hinted {
            inner,
            hint,
            handed: None,
        }
    }

    /// Names the owner slot in `head`, if this is the first header block.
    fn add_hint(&mut self, head: &mut Response<()>) {
        if let Some(owner) = self.hint.take() {
            head.headers_mut()
                .insert(OWNER_SLOT, HeaderValue::from(owner.get()));
        }
    }

    /// Sends the response's last frame with `send`; for a handed call that
    /// isn't shielded, then drops the call's stream and ends the call.
    fn last(
        &mut self,
        send: impl FnOnce(&mut S) -> Result<(), StreamGone>,
    ) -> Result<(), StreamGone> {
        let sent = send(&mut self.inner);
        if let Some(handed) = &self.handed
            && !handed.shielded
        {
            drop(std::mem::replace(&mut self.inner, (handed.closed)()));
            handed.end.end();
        }
        sent
    }
}

impl Hinted<Box<dyn ServerStream + Send>> {
    /// The stream of a call handed here, which ends the call with its last
    /// frame (`end`, shared with the call's task).
    pub(crate) fn handed(
        inner: Box<dyn ServerStream + Send>,
        hint: Option<SlotId>,
        end: HandedEnd,
    ) -> Self {
        Hinted {
            inner,
            hint,
            handed: Some(Handed {
                end,
                shielded: false,
                closed: || Box::new(Closed),
            }),
        }
    }
}

/// The end of a call handed here (its [`CallEnded`]), shared by its stream
/// and its task: the stream ends the call with its last frame, unless the
/// call is shielded; the task, as it ends ([`EndsWithTask`]), unless that
/// came first.
#[derive(Clone)]
pub(crate) struct HandedEnd(Rc<Cell<Option<CallEnded>>>);

impl HandedEnd {
    pub(crate) fn new(ended: CallEnded) -> Self {
        HandedEnd(Rc::new(Cell::new(Some(ended))))
    }

    /// Tells the slot that accepted the call that it ended, unless that was
    /// done.
    fn end(&self) {
        drop(self.0.take());
    }
}

/// Ends a handed call ([`HandedEnd`]) when dropped: the call's task keeps
/// it.
pub(crate) struct EndsWithTask(pub(crate) HandedEnd);

impl Drop for EndsWithTask {
    fn drop(&mut self) {
        self.0.end();
    }
}

/// What stays of a handed call's stream once its last frame is out (the
/// stream itself is dropped with that frame): a request that has ended,
/// and nothing more to send.
struct Closed;

impl ServerStream for Closed {
    fn poll_data(&mut self, _cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        Poll::Ready(None)
    }

    fn release_capacity(&mut self, _n: usize) {}

    fn poll_reset(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Ready(())
    }

    fn send_headers(&mut self, _head: Response<()>, _end: bool) -> Result<(), StreamGone> {
        Err(StreamGone)
    }

    fn poll_capacity(
        &mut self,
        _cx: &mut Context<'_>,
        _len: usize,
    ) -> Poll<Result<(), StreamGone>> {
        Poll::Ready(Err(StreamGone))
    }

    fn send_data(&mut self, _chunk: Chunk) -> Result<(), StreamGone> {
        Err(StreamGone)
    }

    fn send_trailers(&mut self, _trailers: HeaderMap) -> Result<(), StreamGone> {
        Err(StreamGone)
    }

    fn reset(&mut self, _code: u32) {}
}

impl<S: ServerStream> ServerStream for Hinted<S> {
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        self.inner.poll_data(cx)
    }

    fn release_capacity(&mut self, n: usize) {
        self.inner.release_capacity(n);
    }

    fn poll_reset(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.inner.poll_reset(cx)
    }

    fn send_headers(&mut self, mut head: Response<()>, end: bool) -> Result<(), StreamGone> {
        self.add_hint(&mut head);
        if end {
            self.last(|inner| inner.send_headers(head, true))
        } else {
            self.inner.send_headers(head, false)
        }
    }

    fn send_response(
        &mut self,
        mut head: Response<()>,
        body: Bytes,
        head_only: bool,
    ) -> Result<(), StreamGone> {
        self.add_hint(&mut head);
        self.inner.send_response(head, body, head_only)
    }

    fn poll_capacity(&mut self, cx: &mut Context<'_>, len: usize) -> Poll<Result<(), StreamGone>> {
        self.inner.poll_capacity(cx, len)
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamGone> {
        self.inner.send_data(chunk)
    }

    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone> {
        self.last(|inner| inner.send_trailers(trailers))
    }

    // coverage: unreachable (`finish_body` is called only by the HTTP adapter, whose calls aren't handed across slots)
    fn finish_body(&mut self) -> Result<(), StreamGone> {
        self.inner.finish_body()
    }

    fn peer_header_limit(&self) -> Option<u32> {
        self.inner.peer_header_limit()
    }

    fn reset(&mut self, code: u32) {
        let _ = self.last(|inner| {
            inner.reset(code);
            Ok(())
        });
    }

    fn shield(&mut self) {
        if let Some(handed) = &mut self.handed {
            handed.shielded = true;
        }
    }

    // coverage: unreachable (only a relay asks, of the stream it keeps, which is never hinted)
    fn receive_window(&self) -> usize {
        self.inner.receive_window()
    }

    fn read_ahead(&self) -> Option<&ReadAhead> {
        self.inner.read_ahead()
    }

    // coverage: unreachable (a hinted call runs here: nothing changes what it carries)
    fn read_ahead_mut(&mut self) -> Option<&mut ReadAhead> {
        self.inner.read_ahead_mut()
    }

    fn take_read_ahead(&mut self) -> Option<ReadAhead> {
        self.inner.take_read_ahead()
    }
}

impl ServerStream for Box<dyn ServerStream + Send> {
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        (**self).poll_data(cx)
    }

    fn release_capacity(&mut self, n: usize) {
        (**self).release_capacity(n);
    }

    fn poll_reset(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        (**self).poll_reset(cx)
    }

    fn send_headers(&mut self, head: Response<()>, end: bool) -> Result<(), StreamGone> {
        (**self).send_headers(head, end)
    }

    fn poll_capacity(&mut self, cx: &mut Context<'_>, len: usize) -> Poll<Result<(), StreamGone>> {
        (**self).poll_capacity(cx, len)
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamGone> {
        (**self).send_data(chunk)
    }

    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone> {
        (**self).send_trailers(trailers)
    }

    fn send_response(
        &mut self,
        head: Response<()>,
        body: Bytes,
        head_only: bool,
    ) -> Result<(), StreamGone> {
        (**self).send_response(head, body, head_only)
    }

    // coverage: unreachable (`finish_body` is called only by the HTTP adapter, whose calls aren't handed across slots)
    fn finish_body(&mut self) -> Result<(), StreamGone> {
        (**self).finish_body()
    }

    fn peer_header_limit(&self) -> Option<u32> {
        (**self).peer_header_limit()
    }

    // coverage: unreachable (reached only by compio-sim fault sites (`reset`))
    fn reset(&mut self, code: u32) {
        (**self).reset(code);
    }

    // coverage: unreachable (only a relay asks, of a stream that can't leave its slot, which is never boxed)
    fn receive_window(&self) -> usize {
        (**self).receive_window()
    }

    fn read_ahead(&self) -> Option<&ReadAhead> {
        (**self).read_ahead()
    }

    // coverage: unreachable (a bridge clears what the call carries before boxing it)
    fn read_ahead_mut(&mut self) -> Option<&mut ReadAhead> {
        (**self).read_ahead_mut()
    }

    fn take_read_ahead(&mut self) -> Option<ReadAhead> {
        (**self).take_read_ahead()
    }
}

/// The accepting slot's view of a call that moved: ready once it has ended.
pub(crate) struct Ended(Arc<Mutex<EndState>>);

/// Ends the call for [`Ended`] when dropped.
pub(crate) struct CallEnded(Arc<Mutex<EndState>>);

#[derive(Default)]
pub(super) struct EndState {
    pub(super) ended: bool,
    pub(super) waker: Option<crate::rt::RemoteWaker>,
}

pub(super) fn ended() -> (Ended, CallEnded) {
    let state = Arc::new(Mutex::new(EndState::default()));
    (Ended(state.clone()), CallEnded(state))
}

impl Future for Ended {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.ended {
            return Poll::Ready(());
        }
        crate::rt::RemoteWaker::store(&mut state.waker, cx.waker());
        Poll::Pending
    }
}

impl Drop for CallEnded {
    fn drop(&mut self) {
        let waker = {
            let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
            state.ended = true;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.waker().wake_by_ref();
        }
    }
}

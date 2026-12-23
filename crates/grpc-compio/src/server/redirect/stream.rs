use super::*;

/// A call's stream whose response names the slot that owns the call's key:
/// `compio-owner-slot` in its first header block, which is the
/// Trailers-Only block when the call ends at once. The handler's own
/// response metadata is untouched; trailers that follow headers get
/// nothing.
pub(crate) struct Hinted<S> {
    pub(crate) inner: S,
    /// The owner slot, until the first header block is out.
    pub(crate) hint: Option<SlotId>,
}

impl<S> Hinted<S> {
    pub(crate) fn new(inner: S, hint: Option<SlotId>) -> Self {
        Hinted { inner, hint }
    }

    /// Names the owner slot in `head`, if this is the first header block.
    fn add_hint(&mut self, head: &mut Response<()>) {
        if let Some(owner) = self.hint.take() {
            head.headers_mut()
                .insert(OWNER_SLOT, HeaderValue::from(owner.get()));
        }
    }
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
        self.inner.send_headers(head, end)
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
        self.inner.send_trailers(trailers)
    }

    // coverage: unreachable (`finish_body` is called only by the HTTP adapter, whose calls aren't handed across slots)
    fn finish_body(&mut self) -> Result<(), StreamGone> {
        self.inner.finish_body()
    }

    fn peer_header_limit(&self) -> Option<u32> {
        self.inner.peer_header_limit()
    }

    // coverage: unreachable (reached only by compio-sim fault sites (`reset`))
    fn reset(&mut self, code: u32) {
        self.inner.reset(code);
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

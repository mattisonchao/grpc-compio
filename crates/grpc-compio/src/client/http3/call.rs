use super::*;

pub(super) enum Sending {
    Idle(Box<SendHalf>),
    Busy(SendOp),
    /// The request was reset, or a send failed.
    Done,
}

pub(super) enum Receiving {
    Head(HeadOp),
    Body(Box<RecvHalf>),
    Gone,
    /// A call sent in early data failed: its status, until the handshake
    /// tells whether the server turned the early data down.
    EarlyFailed(Status),
}

/// Tells an operation in flight on one side of a call's stream (a send, or
/// the wait for the response head) to stop that side with a code: the
/// operation owns the stream half, so only it can.
#[derive(Default)]
pub(super) struct Stop {
    pub(super) code: Cell<Option<H3Code>>,
    pub(super) wakers: RefCell<Vec<Waker>>,
}

impl Stop {
    pub(super) fn set(&self, code: H3Code) {
        if self.code.get().is_none() {
            self.code.set(Some(code));
            for waker in self.wakers.take() {
                waker.wake();
            }
        } // coverage: unreachable (the call already ended)
    }

    pub(super) fn poll(&self, cx: &mut Context<'_>) -> Poll<H3Code> {
        if let Some(code) = self.code.get() {
            return Poll::Ready(code);
        }
        let mut wakers = self.wakers.borrow_mut();
        if !wakers.iter().any(|waker| waker.will_wake(cx.waker())) {
            wakers.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

/// `op`'s output, or the code `stop` was set with if that comes first.
pub(super) async fn unless_stopped<T>(
    stop: &Stop,
    op: impl Future<Output = T>,
) -> Result<T, H3Code> {
    let mut op = pin!(op);
    poll_fn(|cx| {
        if let Poll::Ready(code) = stop.poll(cx) {
            return Poll::Ready(Err(code));
        }
        op.as_mut().poll(cx).map(Ok)
    })
    .await
}

/// One call's HTTP/3 request stream, on the client.
pub(super) struct H3Call {
    pub(super) http3: Rc<Http3>,
    /// The call's slot among the connection's waiting calls.
    pub(super) id: u64,
    /// The call still counts among the connection's live calls.
    pub(super) live: bool,
    /// Stops the send in flight.
    pub(super) stop_send: Rc<Stop>,
    /// Stops the wait for the response head.
    pub(super) stop_head: Rc<Stop>,
    pub(super) sending: Sending,
    /// The request has been finished (or is being, after the send in
    /// flight).
    pub(super) send_finished: bool,
    /// The task waiting for the send in flight.
    pub(super) send_waiter: Option<Waker>,
    pub(super) receiving: Receiving,
    /// Response bytes handed to the call and not released yet.
    pub(super) held: usize,
    /// The task waiting for room under the window.
    pub(super) reader: Option<Waker>,
    /// The call went out in 0-RTT early data.
    pub(super) sent_early: bool,
    /// The server turned the early data down, so never saw the call: it
    /// may be retried (as a refused stream).
    pub(super) refused: bool,
    /// The task reading the response, which also drives the sends: a send
    /// queued from another task (the request body's) wakes it.
    pub(super) receiver: Option<Waker>,
    /// What `grpc.client.stream` injects when the response head arrives,
    /// under compio-sim.
    #[cfg(compio_sim)]
    pub(super) fault: Option<crate::rt::sim::fault::Fault>,
}

impl H3Call {
    pub(super) fn new(http3: Rc<Http3>, send: SendHalf, recv: RecvHalf) -> Self {
        let mut recv = recv;
        let stop_head = Rc::new(Stop::default());
        let stop = stop_head.clone();
        let head: HeadOp = Box::pin(async move {
            match unless_stopped(&stop, recv.recv_response()).await {
                Ok(response) => (recv, Some(response)),
                Err(code) => {
                    recv.stop_sending(code);
                    (recv, None)
                }
            }
        });
        let calls = &http3.calls;
        calls.count.set(calls.count.get() + 1);
        calls.live.set(calls.live.get() + 1);
        let id = calls.next.get();
        calls.next.set(id + 1);
        H3Call {
            http3,
            id,
            live: true,
            stop_send: Rc::new(Stop::default()),
            stop_head,
            sending: Sending::Idle(Box::new(send)),
            send_finished: false,
            send_waiter: None,
            receiving: Receiving::Head(head),
            held: 0,
            reader: None,
            receiver: None,
            #[cfg(compio_sim)]
            fault: None,
            sent_early: false,
            refused: false,
        }
    }

    /// Drives the send in flight. Ready once there is none: `Err` if the
    /// request can't send any more.
    pub(super) fn drive(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamClosed>> {
        let Sending::Busy(op) = &mut self.sending else {
            return Poll::Ready(match self.sending {
                Sending::Done => Err(StreamClosed),
                _ => Ok(()),
            });
        };
        let (send, sent) = ready!(op.as_mut().poll(cx));
        if let Some(waiter) = self.send_waiter.take() {
            waiter.wake();
        }
        if sent {
            self.sending = Sending::Idle(Box::new(send));
            Poll::Ready(Ok(()))
        } else {
            self.sending = Sending::Done;
            Poll::Ready(Err(StreamClosed))
        }
    }

    /// Drives the send in flight from the task reading the response, and
    /// remembers that task for sends queued later.
    pub(super) fn drive_as_receiver(&mut self, cx: &mut Context<'_>) {
        let _ = self.drive(cx);
        match &self.receiver {
            Some(waker) if waker.will_wake(cx.waker()) => {}
            _ => self.receiver = Some(cx.waker().clone()),
        }
    }

    /// Runs `op` after the send in flight, if any.
    pub(super) fn then<F, Fut>(&mut self, op: F)
    where
        F: FnOnce(SendHalf) -> Fut + 'static,
        Fut: Future<Output = (SendHalf, bool)> + 'static,
    {
        self.sending = match std::mem::replace(&mut self.sending, Sending::Done) {
            Sending::Idle(send) => Sending::Busy(Box::pin(op(*send))),
            Sending::Busy(earlier) => Sending::Busy(Box::pin(async move {
                match earlier.await {
                    (send, true) => op(send).await,
                    failed => failed,
                }
            })),
            Sending::Done => Sending::Done,
        };
        if let Some(receiver) = self.receiver.take() {
            receiver.wake();
        }
    }

    /// No longer counts among the connection's live calls.
    pub(super) fn done(&mut self) {
        if std::mem::replace(&mut self.live, false) {
            let calls = &self.http3.calls;
            calls.live.set(calls.live.get() - 1);
            if calls.live.get() == 0 {
                calls.wake_driver();
            }
        }
    }

    /// If the client closed the connection: resets the stream, and the
    /// status the call ends with. Otherwise the call is woken when it does.
    pub(super) fn closed_now(&mut self, cx: &mut Context<'_>) -> Option<Status> {
        let Some(closed) = self.http3.closed() else {
            let mut waiting = self.http3.calls.waiting.borrow_mut();
            match waiting.get_mut(&self.id) {
                Some(waker) if waker.will_wake(cx.waker()) => {}
                Some(waker) => waker.clone_from(cx.waker()),
                None => {
                    waiting.insert(self.id, cx.waker().clone());
                }
            }
            return None;
        };
        self.reset(Reset::Cancel);
        Some(closed)
    }
}

impl Drop for H3Call {
    fn drop(&mut self) {
        self.done();
        let calls = &self.http3.calls;
        calls.waiting.borrow_mut().remove(&self.id);
        calls.count.set(calls.count.get().saturating_sub(1));
        if calls.count.get() == 0 {
            calls.wake_driver();
        }
    }
}

/// Whether a send on `send` that `unless_stopped` ran went through; if the
/// call was stopped first, the request is reset with the stop's code.
pub(super) fn sent(send: &mut SendHalf, result: Result<Result<(), StreamError>, H3Code>) -> bool {
    match result {
        Ok(result) => result.is_ok(),
        Err(code) => {
            send.stop_stream(code);
            false
        }
    }
}

#[cfg(compio_sim)]
impl H3Call {
    /// `grpc.client.stream`, as the response head arrives: as on HTTP/2,
    /// with the HTTP/2 code taken to its HTTP/3 counterpart.
    pub(super) fn inject_fault(&mut self, expired: bool) -> Option<Status> {
        use crate::rt::sim::fault::Fault;
        match self.fault.take()? {
            Fault::Reset(code) => {
                let code = match h2::Reason::from(code) {
                    h2::Reason::CANCEL => H3Code::H3_REQUEST_CANCELLED,
                    h2::Reason::REFUSED_STREAM => H3Code::H3_REQUEST_REJECTED,
                    h2::Reason::ENHANCE_YOUR_CALM => H3Code::H3_EXCESSIVE_LOAD,
                    _ => H3Code::H3_INTERNAL_ERROR,
                };
                self.reset(Reset::Cancel);
                Some(reset_status(code, expired))
            }
            Fault::GoAway => {
                self.http3.going_away.set(true);
                self.http3.ended.nudge();
                None
            }
            _ => None,
        }
    }
}

mod stream;

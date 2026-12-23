use super::*;

/// What a pump reports for one entity.
#[derive(Debug, Clone)]
pub(in crate::channelz) enum Stats {
    Calls(CallStats, ConnectivityState, ChannelTrace),
    Socket(SocketStats),
}

/// One reader's request: the ids it wants, and where to put the answer.
pub(in crate::channelz) struct Ask {
    pub(in crate::channelz) ids: Vec<u64>,
    pub(in crate::channelz) reply: Arc<Reply>,
}

#[derive(Default)]
pub(in crate::channelz) struct MailboxState {
    pub(in crate::channelz) asks: Vec<Ask>,
    /// The pump task on the owning slot, woken by readers on any thread:
    /// through the wake gate, kept while the task stays the same.
    pub(in crate::channelz) pump: Option<rt::RemoteWaker>,
    pub(in crate::channelz) closed: bool,
}

/// Where readers on any thread leave requests for one scope.
#[derive(Default)]
pub(in crate::channelz) struct Mailbox(Mutex<MailboxState>);

impl Mailbox {
    pub(in crate::channelz) fn lock(&self) -> MutexGuard<'_, MailboxState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Asks for the stats of `ids`. A closed scope answers at once, with
    /// nothing.
    pub(in crate::channelz) fn ask(&self, ids: Vec<u64>) -> Arc<Reply> {
        let reply = Arc::new(Reply::default());
        let mut state = self.lock();
        if state.closed {
            drop(state);
            reply.fill(HashMap::new());
            return reply;
        }
        state.asks.push(Ask {
            ids,
            reply: reply.clone(),
        });
        let pump = state.pump.as_ref().map(|pump| pump.waker().clone());
        drop(state);
        if let Some(pump) = pump {
            pump.wake();
        }
        reply
    }

    /// No more answers: answers what is waiting with nothing and stops the
    /// pump.
    pub(in crate::channelz) fn close(&self) {
        let mut state = self.lock();
        state.closed = true;
        let asks = std::mem::take(&mut state.asks);
        let pump = state.pump.take().map(|pump| pump.waker().clone());
        drop(state);
        for ask in asks {
            ask.reply.fill(HashMap::new());
        }
        if let Some(pump) = pump {
            pump.wake();
        }
    }

    /// The asks waiting, or `None` once closed.
    pub(in crate::channelz) fn poll_asks(&self, cx: &mut Context<'_>) -> Poll<Option<Vec<Ask>>> {
        let mut state = self.lock();
        if state.closed {
            return Poll::Ready(None);
        }
        if state.asks.is_empty() {
            rt::RemoteWaker::store(&mut state.pump, cx.waker());
            return Poll::Pending;
        }
        Poll::Ready(Some(std::mem::take(&mut state.asks)))
    }
}

#[derive(Default)]
pub(in crate::channelz) struct ReplyState {
    pub(in crate::channelz) answer: Option<HashMap<u64, Stats>>,
    /// The reader waiting for the answer, woken from the owning slot:
    /// through the wake gate.
    pub(in crate::channelz) waker: Option<Waker>,
}

/// The answer to one ask, filled on the owning slot.
#[derive(Default)]
pub(in crate::channelz) struct Reply(Mutex<ReplyState>);

impl Reply {
    pub(in crate::channelz) fn fill(&self, answer: HashMap<u64, Stats>) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        state.answer = Some(answer);
        let waker = state.waker.take();
        drop(state);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Waits for the answer.
    pub(in crate::channelz) async fn wait(&self) -> HashMap<u64, Stats> {
        poll_fn(|cx| {
            let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            match state.answer.take() {
                Some(answer) => Poll::Ready(answer),
                None => {
                    state.waker = Some(rt::remote_waker(cx.waker()));
                    Poll::Pending
                }
            }
        })
        .await
    }
}

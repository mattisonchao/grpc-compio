//! A TCP proxy in front of a server, which a test holds, opens, refuses or cuts.

#[allow(clippy::wildcard_imports)]
use super::*;

/// What a [`Gate`] does with connections.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GateMode {
    /// Accepts them and lets nothing through: the client stays connecting.
    Hold,
    /// Forwards them to the upstream.
    Pass,
    /// Closes them at once: the client's connection attempts fail.
    Refuse,
}

/// A TCP proxy in front of a server, which the test holds, opens, refuses
/// or cuts.
pub(crate) struct Gate {
    addr: SocketAddr,
    state: Rc<GateState>,
    _accepting: rt::JoinHandle<()>,
}

pub(super) struct GateState {
    mode: Cell<GateMode>,
    /// Bumped by a cut: connections of an older epoch close.
    epoch: Cell<u64>,
    next_id: Cell<u64>,
    wakers: RefCell<HashMap<u64, Waker>>,
}

impl GateState {
    fn wake_all(&self) {
        let wakers: Vec<Waker> = self.wakers.borrow_mut().drain().map(|(_, w)| w).collect();
        for w in wakers {
            w.wake();
        }
    }
}

impl Gate {
    /// A proxy to `upstream`, starting in `mode`.
    pub(crate) async fn start(upstream: SocketAddr, mode: GateMode) -> Gate {
        let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Rc::new(GateState {
            mode: Cell::new(mode),
            epoch: Cell::new(0),
            next_id: Cell::new(0),
            wakers: RefCell::new(HashMap::new()),
        });
        let accepting = {
            let state = state.clone();
            rt::spawn(async move {
                while let Ok((client, _)) = listener.accept().await {
                    if state.mode.get() == GateMode::Refuse {
                        continue;
                    }
                    rt::spawn(gate_connection(state.clone(), client, upstream)).detach();
                }
            })
        };
        Gate {
            addr,
            state,
            _accepting: accepting,
        }
    }

    /// The address clients connect to.
    pub(crate) fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Treats held and new connections as `mode` says.
    pub(crate) fn set(&self, mode: GateMode) {
        self.state.mode.set(mode);
        self.state.wake_all();
    }

    /// Closes every connection open now.
    pub(crate) fn cut(&self) {
        self.state.epoch.set(self.state.epoch.get() + 1);
        self.state.wake_all();
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.cut();
    }
}

pub(super) async fn gate_connection(
    state: Rc<GateState>,
    mut client: rt::TcpStream,
    upstream: SocketAddr,
) {
    let epoch = state.epoch.get();
    let id = state.next_id.get();
    state.next_id.set(id + 1);
    let pass = poll_fn(|cx| {
        if state.epoch.get() != epoch {
            return Poll::Ready(false);
        }
        match state.mode.get() {
            GateMode::Pass => Poll::Ready(true),
            GateMode::Refuse => Poll::Ready(false),
            GateMode::Hold => {
                state.wakers.borrow_mut().insert(id, cx.waker().clone());
                Poll::Pending
            }
        }
    })
    .await;
    if !pass {
        return;
    }
    let Ok(mut server) = rt::TcpStream::connect(upstream).await else {
        return;
    };
    let mut copy = std::pin::pin!(tokio::io::copy_bidirectional(&mut client, &mut server));
    poll_fn(|cx| {
        if state.epoch.get() != epoch || copy.as_mut().poll(cx).is_ready() {
            return Poll::Ready(());
        }
        state.wakers.borrow_mut().insert(id, cx.waker().clone());
        Poll::Pending
    })
    .await;
    state.wakers.borrow_mut().remove(&id);
}

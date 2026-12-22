//! [`Client`]: a future run once in a simulated process of its own.

use std::cell::RefCell;
use std::fmt;
use std::future::{Future, poll_fn};
use std::rc::Rc;
use std::task::{Poll, Waker};

use compio_sim::machine::Machine;
use compio_sim::net::Group;
use compio_sim::process::{self, Process};

/// The output of a client's future, and who waits for it.
type Output<T> = Rc<RefCell<(Option<T>, Option<Waker>)>>;

/// A client started with [`Cluster::spawn_client`](super::Cluster::spawn_client):
/// a future that runs once, in a process of its own on a machine of its
/// own.
pub struct Client<T> {
    process: Process,
    output: Output<T>,
}

impl<T> fmt::Debug for Client<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("process", &self.process)
            .field("done", &self.output.borrow().0.is_some())
            .finish()
    }
}

impl<T: 'static> Client<T> {
    /// Starts `future` on slot 0 of the process `process` describes. A
    /// restart of the process doesn't run it again.
    pub(super) fn spawn(
        process: process::Builder,
        future: impl Future<Output = T> + 'static,
    ) -> Self {
        let output: Output<T> = Rc::default();
        let future = RefCell::new(Some(future));
        let process = process.spawn({
            let output = output.clone();
            move || {
                let future = future.borrow_mut().take();
                let output = output.clone();
                async move {
                    if let Some(future) = future {
                        let value = future.await;
                        let mut output = output.borrow_mut();
                        output.0 = Some(value);
                        if let Some(waker) = output.1.take() {
                            waker.wake();
                        }
                    }
                }
            }
        });
        Self { process, output }
    }
}

impl<T> Client<T> {
    /// The client's process.
    pub fn process(&self) -> Process {
        self.process
    }

    /// The client's machine.
    pub fn machine(&self) -> Machine {
        self.process.machine()
    }

    /// Waits for the client's output. It never comes if the client's
    /// process is killed before its future ends.
    pub async fn join(self) -> T {
        poll_fn(|cx| {
            let mut output = self.output.borrow_mut();
            match output.0.take() {
                Some(value) => Poll::Ready(value),
                None => {
                    output.1 = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }
}

impl<T> From<&Client<T>> for Group {
    fn from(client: &Client<T>) -> Self {
        client.machine().into()
    }
}

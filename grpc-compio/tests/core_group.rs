//! CoreGroup on compio (one thread and runtime per core) and under the
//! deterministic runtime (every core is a task in one simulation).
//!
//! Core 0 is the test's own task: it drains its inbox while it waits for
//! replies, which other cores send it as jobs.

use std::cell::Cell;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use grpc_compio::routing::{CoreGroup, CoreHandle, CoreId, HashPlacement, Inbox};
use grpc_compio::rt;

thread_local! {
    /// The core whose job is running on this thread.
    static CORE: Cell<Option<CoreId>> = const { Cell::new(None) };
}

fn current_core() -> CoreId {
    CORE.get().expect("not running inside a core's job")
}

/// Drains `inbox`, marking each job with its core.
async fn run_core(mut inbox: Inbox) {
    let id = inbox.id();
    while let Some(job) = inbox.recv().await {
        CORE.set(Some(id));
        job();
        CORE.set(None);
    }
}

/// A group whose cores 1..n run elsewhere, and whose core 0 is the test.
struct Cores {
    group: CoreGroup,
    main: Inbox,
    #[cfg(not(grpc_compio_sim))]
    runners: Vec<std::thread::JoinHandle<()>>,
    #[cfg(grpc_compio_sim)]
    runners: Vec<rt::JoinHandle<()>>,
}

impl Cores {
    fn start(n: u32) -> Self {
        let group = CoreGroup::new(n);
        let main = group.take_inbox(CoreId::new(0)).unwrap();
        let runners = (1..n)
            .map(|i| {
                let inbox = group.take_inbox(CoreId::new(i)).unwrap();
                #[cfg(not(grpc_compio_sim))]
                {
                    std::thread::spawn(move || rt::block_on(run_core(inbox)))
                }
                #[cfg(grpc_compio_sim)]
                {
                    rt::spawn(run_core(inbox))
                }
            })
            .collect();
        Cores {
            group,
            main,
            runners,
        }
    }

    fn handle(&self, core: u32) -> CoreHandle {
        self.group.handle(CoreId::new(core))
    }

    /// Runs core 0's jobs until `done`.
    async fn drive(&mut self, done: impl Fn() -> bool) {
        let main = &mut self.main;
        rt::timeout(Duration::from_secs(30), async {
            while !done() {
                let job = main.recv().await.expect("core 0's inbox closed");
                CORE.set(Some(CoreId::new(0)));
                job();
                CORE.set(None);
            }
        })
        .await
        .expect("timed out waiting for other cores");
    }

    /// Closes the group and waits for every core to finish.
    async fn stop(self) {
        self.group.close();
        for runner in self.runners {
            #[cfg(not(grpc_compio_sim))]
            runner.join().unwrap();
            #[cfg(grpc_compio_sim)]
            runner.await.unwrap();
        }
    }
}

type Replies<T> = Arc<Mutex<Vec<T>>>;

fn count<T>(replies: &Replies<T>) -> usize {
    replies.lock().unwrap().len()
}

#[test]
fn jobs_run_on_the_target_core() {
    rt::test(|| async {
        let mut cores = Cores::start(4);
        let replies: Replies<(u32, CoreId)> = Arc::default();
        let back = cores.handle(0);
        for i in 0..4 {
            let (back, replies) = (back.clone(), replies.clone());
            cores
                .handle(i)
                .send(move || {
                    let ran_on = current_core();
                    back.send(move || replies.lock().unwrap().push((i, ran_on)))
                        .unwrap();
                })
                .unwrap();
        }
        cores.drive(|| count(&replies) == 4).await;
        let mut replies = replies.lock().unwrap().clone();
        replies.sort();
        for (i, ran_on) in replies {
            assert_eq!(ran_on, CoreId::new(i));
        }
        cores.stop().await;
    });
}

#[test]
fn token_passes_around_the_ring() {
    // Each hop is sent by the core that received the previous one.
    fn hop(handles: Arc<Vec<CoreHandle>>, left: u32, done: Replies<CoreId>) {
        let me = current_core();
        if left == 0 {
            // Reply to core 0 with a job, so its drive loop wakes and sees it.
            let back = handles[0].clone();
            drop(handles);
            back.send(move || done.lock().unwrap().push(me)).unwrap();
            return;
        }
        let next = handles[(me.index() + 1) % handles.len()].clone();
        assert_eq!(next.id().index(), (me.index() + 1) % handles.len());
        next.send(move || hop(handles, left - 1, done)).unwrap();
    }

    rt::test(|| async {
        let n = 5;
        let mut cores = Cores::start(n);
        let handles: Arc<Vec<_>> = Arc::new((0..n).map(|i| cores.handle(i)).collect());
        let done: Replies<CoreId> = Arc::default();
        let hops = 3 * n + 2;
        {
            let (handles, done) = (handles.clone(), done.clone());
            cores
                .handle(0)
                .send(move || hop(handles, hops, done))
                .unwrap();
        }
        cores.drive(|| count(&done) == 1).await;
        assert_eq!(done.lock().unwrap()[0], CoreId::new(hops % n));
        drop(handles);
        cores.stop().await;
    });
}

#[test]
fn spawned_tasks_use_core_local_state() {
    rt::test(|| async {
        let mut cores = Cores::start(3);
        let replies: Replies<(CoreId, u32)> = Arc::default();
        let back = cores.handle(0);
        for i in 1..3 {
            let (back, replies) = (back.clone(), replies.clone());
            cores
                .handle(i)
                .spawn(move || {
                    let me = current_core();
                    // !Send state, living on the target core.
                    let state = Rc::new(Cell::new(0u32));
                    async move {
                        for _ in 0..3 {
                            rt::sleep(Duration::from_millis(1)).await;
                            state.set(state.get() + 1);
                        }
                        let total = state.get();
                        back.send(move || replies.lock().unwrap().push((me, total)))
                            .unwrap();
                    }
                })
                .unwrap();
        }
        cores.drive(|| count(&replies) == 2).await;
        let mut replies = replies.lock().unwrap().clone();
        replies.sort();
        assert_eq!(replies, [(CoreId::new(1), 3), (CoreId::new(2), 3)]);
        cores.stop().await;
    });
}

#[test]
fn many_senders_keep_their_own_order() {
    rt::test(|| async {
        let n = 4;
        let per_sender = 200;
        let mut cores = Cores::start(n);
        let seen: Replies<(CoreId, u32)> = Arc::default();
        let target = cores.handle(0);
        for i in 1..n {
            let (target, seen) = (target.clone(), seen.clone());
            cores
                .handle(i)
                .send(move || {
                    let me = current_core();
                    for seq in 0..per_sender {
                        let seen = seen.clone();
                        target
                            .send(move || seen.lock().unwrap().push((me, seq)))
                            .unwrap();
                    }
                })
                .unwrap();
        }
        let total = ((n - 1) * per_sender) as usize;
        cores.drive(|| count(&seen) == total).await;
        let seen = seen.lock().unwrap().clone();
        for i in 1..n {
            let from: Vec<u32> = seen
                .iter()
                .filter(|(c, _)| *c == CoreId::new(i))
                .map(|&(_, s)| s)
                .collect();
            assert_eq!(from, (0..per_sender).collect::<Vec<_>>());
        }
        cores.stop().await;
    });
}

#[test]
fn keys_go_to_their_owner() {
    // The pattern core routing uses: the accepting core computes the owner of
    // a key and hands the work to it.
    rt::test(|| async {
        let n = 4;
        let mut cores = Cores::start(n);
        let placement = HashPlacement::new(n);
        let handles: Arc<Vec<_>> = Arc::new((0..n).map(|i| cores.handle(i)).collect());
        let replies: Replies<(u64, CoreId)> = Arc::default();
        let keys = 64u64;
        for key in 0..keys {
            let owner = placement.core(key);
            let (back, replies) = (handles[0].clone(), replies.clone());
            handles[owner.index()]
                .send(move || {
                    let me = current_core();
                    back.send(move || replies.lock().unwrap().push((key, me)))
                        .unwrap();
                })
                .unwrap();
        }
        cores.drive(|| count(&replies) == keys as usize).await;
        for &(key, ran_on) in replies.lock().unwrap().iter() {
            assert_eq!(ran_on, placement.core(key), "key {key}");
        }
        drop(handles);
        cores.stop().await;
    });
}

#[test]
fn close_runs_queued_jobs_then_stops() {
    rt::test(|| async {
        let cores = Cores::start(3);
        let ran: Arc<Mutex<u32>> = Arc::default();
        for i in 1..3 {
            for _ in 0..10 {
                let ran = ran.clone();
                cores
                    .handle(i)
                    .send(move || *ran.lock().unwrap() += 1)
                    .unwrap();
            }
        }
        let handle = cores.handle(1);
        cores.stop().await;
        assert_eq!(*ran.lock().unwrap(), 20, "queued jobs run before stopping");
        assert!(handle.send(|| {}).is_err(), "sends fail once closed");
    });
}

#[test]
fn idle_core_wakes_for_a_job() {
    // The receiving core is parked waiting when the job arrives.
    rt::test(|| async {
        let mut cores = Cores::start(2);
        rt::sleep(Duration::from_millis(20)).await;
        let replies: Replies<CoreId> = Arc::default();
        let (back, r) = (cores.handle(0), replies.clone());
        cores
            .handle(1)
            .send(move || {
                let me = current_core();
                back.send(move || r.lock().unwrap().push(me)).unwrap();
            })
            .unwrap();
        cores.drive(|| count(&replies) == 1).await;
        assert_eq!(replies.lock().unwrap()[0], CoreId::new(1));
        cores.stop().await;
    });
}

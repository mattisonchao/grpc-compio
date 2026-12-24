use super::*;

#[test]
fn random_numbers_vary() {
    let draws: std::collections::HashSet<u64> = (0..1000).map(|_| random_u64()).collect();
    assert_eq!(draws.len(), 1000);
    // Both halves of the range show up.
    assert!(draws.iter().any(|&x| x >> 63 == 1));
    assert!(draws.iter().any(|&x| x >> 63 == 0));
}

#[test]
fn far_deadlines_arm_a_year_at_most_and_never_none() {
    let t0 = Instant::now();
    let year = crate::util::LONGEST_TIMER;
    let soon = t0 + Duration::from_secs(1);
    assert_eq!(arm(t0, soon), Arm::Until(soon));
    assert_eq!(arm(soon, t0), Arm::Until(t0), "a passed deadline");
    assert_eq!(arm(t0, t0 + year), Arm::Until(t0 + year));
    assert_eq!(arm(t0, t0 + 2 * year), Arm::Until(t0 + year));
    assert_eq!(arm(t0, t0 + NEVER), Arm::Never);
    assert_eq!(arm(t0, crate::util::later(t0, Duration::MAX)), Arm::Never);
}

// `Duration::MAX` once reached compio's timer, which macOS's kqueue
// rejects (EINVAL, a panic in compio): no timer is armed for "never",
// and none longer than a year.
#[test]
fn duration_max_sleeps_and_timeouts_never_come() {
    super::super::test(|| async {
        let short = Duration::from_millis(10);
        assert_eq!(timeout(Duration::MAX, async { 7 }).await, Ok(7));
        let never = crate::util::later(now(), Duration::MAX);
        assert_eq!(timeout_at(never, async { 8 }).await, Ok(8));
        assert_eq!(timeout(short, sleep(Duration::MAX)).await, Err(Elapsed));
        assert_eq!(timeout(short, sleep_until(never)).await, Err(Elapsed));
        // Far, but not never: armed a year at a time.
        let two_years = 2 * crate::util::LONGEST_TIMER;
        assert_eq!(timeout(two_years, async { 9 }).await, Ok(9));
        assert_eq!(timeout(short, sleep(two_years)).await, Err(Elapsed));
        assert_eq!(
            timeout(two_years, sleep(short)).await,
            Ok(()),
            "a near sleep inside a far timeout"
        );
    });
}

#[test]
fn yield_now_returns() {
    super::super::test(|| async {
        yield_now().await;
        let started = now();
        sleep(Duration::from_millis(5)).await;
        assert!(now() - started >= Duration::from_millis(5));
        assert_eq!(
            timeout(Duration::from_millis(1), sleep(Duration::from_secs(5))).await,
            Err(Elapsed)
        );
    });
}

// The h2 pattern behind the bridge and hop deadlock: a call on one slot
// holds its connection's lock while it wakes tasks of the connection's slot,
// and that slot's next poll waits for the same lock. A wake from another
// thread must not wait for the woken runtime to make room: with compio's
// default queue of remote wakes (64), the 65th wake spun forever while the
// woken slot was blocked on the lock.
#[test]
fn many_remote_wakes_under_a_lock_the_woken_slot_waits_for_dont_deadlock() {
    wake_under_lock(REMOTE_WAKES, Wakers::Bare);
}

// Wakers for other threads (`remote_waker`) never wait for room in compio's
// queue, even at its default size: the woken runtime's drainer wakes them.
#[test]
fn gated_remote_wakes_need_no_room_in_compios_queue() {
    wake_under_lock(64, Wakers::Remote);
}

#[derive(Clone, Copy)]
enum Wakers {
    /// The task's own waker, as h2 keeps it when polled bare.
    Bare,
    /// Through `remote_waker`.
    Remote,
}

/// 1,024 wakes of a runtime with room for `queue` remote wakes, from a
/// thread holding a lock the runtime's thread then waits for.
fn wake_under_lock(queue: usize, wakers: Wakers) {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
    use std::task::{Poll, Waker};

    // Well over compio's default.
    const TASKS: usize = 1024;
    let lock = Arc::new(Mutex::new(()));
    let locked = Arc::new(AtomicBool::new(false));
    let (wakers_tx, wakers_rx) = mpsc::channel::<Vec<Waker>>();
    let (done_tx, done_rx) = mpsc::channel();

    // The woken slot: TASKS tasks park, their wakers go to the other
    // thread, then a task waits for the lock while the other thread holds
    // it, blocking this thread as h2's connection task does.
    let woken = {
        let (lock, locked) = (lock.clone(), locked.clone());
        std::thread::spawn(move || {
            let mut builder = builder();
            builder.sync_queue_size(queue);
            run(&build(&builder), async move {
                let parked = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
                let tasks: Vec<_> = (0..TASKS)
                    .map(|_| {
                        let parked = parked.clone();
                        spawn(async move {
                            let mut first = true;
                            std::future::poll_fn(|cx| {
                                if std::mem::take(&mut first) {
                                    parked.borrow_mut().push(match wakers {
                                        Wakers::Bare => cx.waker().clone(),
                                        Wakers::Remote => remote_waker(cx.waker()),
                                    });
                                    Poll::Pending
                                } else {
                                    Poll::Ready(())
                                }
                            })
                            .await;
                        })
                    })
                    .collect();
                while parked.borrow().len() < TASKS {
                    yield_now().await;
                }
                wakers_tx
                    .send(std::mem::take(&mut *parked.borrow_mut()))
                    .expect("the waking thread is there");
                while !locked.load(Ordering::Acquire) {
                    std::hint::spin_loop();
                }
                drop(lock.lock().expect("not poisoned"));
                for task in tasks {
                    task.await.expect("the task ran");
                }
            });
        })
    };
    // The waking slot: wakes every task while it holds the lock.
    let waking = std::thread::spawn(move || {
        let wakers = wakers_rx.recv().expect("the woken thread sends its wakers");
        let guard = lock.lock().expect("not poisoned");
        locked.store(true, Ordering::Release);
        for waker in wakers {
            waker.wake();
        }
        drop(guard);
    });
    std::thread::spawn(move || {
        woken.join().expect("the woken slot ran");
        waking.join().expect("the waking slot ran");
        let _ = done_tx.send(());
    });
    // The two threads are left behind when they deadlock: the test fails
    // instead of hanging.
    done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("two slots deadlocked on a full queue of remote wakes");
}

// compio-executor 0.1.4 aborts the process when a wake from another thread
// runs while the waking thread unwinds a panic. A destructor that tells
// another slot it stopped (a slot whose closure panicked) did that. The wake
// runs in a child process, so a regression fails this test instead of
// aborting the test binary.
#[test]
fn a_wake_from_a_panicking_thread_does_not_abort() {
    let name = "rt::real::tests::wake_from_a_panicking_thread";
    let status = std::process::Command::new(std::env::current_exe().expect("the test binary"))
        .args(["--exact", name, "--ignored", "--test-threads=1"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .expect("the child test runs");
    assert!(status.success(), "the wake aborted the process: {status}");
}

/// Run by `a_wake_from_a_panicking_thread_does_not_abort` in a child
/// process: a thread wakes a task of this runtime from a destructor while it
/// unwinds a panic, and the task runs.
#[test]
#[ignore = "run by a_wake_from_a_panicking_thread_does_not_abort"]
fn wake_from_a_panicking_thread() {
    use std::task::{Poll, Waker};

    struct WakeOnDrop(Waker);
    impl Drop for WakeOnDrop {
        fn drop(&mut self) {
            self.0.wake_by_ref();
        }
    }

    block_on(async {
        let (waker_tx, waker_rx) = std::sync::mpsc::channel::<Waker>();
        let (parked_tx, parked_rx) = std::sync::mpsc::channel::<()>();
        let panicking = std::thread::spawn(move || {
            let waker = waker_rx.recv().expect("the task sends its waker");
            parked_rx
                .recv()
                .expect("the runtime says the task is parked");
            let _wake = WakeOnDrop(waker);
            panic!("the waking thread panics");
        });
        // A task, parked when the wake comes: only then does compio take
        // the path that aborts.
        let mut first = true;
        let task = spawn(std::future::poll_fn(move |cx| {
            if !std::mem::take(&mut first) {
                return Poll::Ready(());
            }
            waker_tx
                .send(remote_waker(cx.waker()))
                .expect("the waking thread is there");
            Poll::Pending
        }));
        yield_now().await;
        parked_tx.send(()).expect("the waking thread is there");
        task.await.expect("the task ran");
        assert!(panicking.join().is_err(), "the waking thread panicked");
    });
}

// What a wake costs, bare and through the gate: on the task's own thread
// (h2 waking a connection's task on its slot), and from another thread
// (ping-pong: one wake in flight at a time). Run with
// `cargo test --release -p grpc-compio --lib -- --ignored wake_costs --nocapture`.
#[test]
#[ignore = "a measurement, not a check"]
fn wake_costs() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::task::{Poll, Waker};

    const N: u64 = 1_000_000;
    let local = |gated: bool| {
        block_on(async move {
            let mut kept: Option<Waker> = None;
            let mut n = 0;
            let start = Instant::now();
            std::future::poll_fn(|cx| {
                n += 1;
                if n == N {
                    return Poll::Ready(());
                }
                let waker = kept.get_or_insert_with(|| {
                    if gated {
                        remote_waker(cx.waker())
                    } else {
                        cx.waker().clone()
                    }
                });
                waker.wake_by_ref();
                Poll::Pending
            })
            .await;
            start.elapsed()
        })
    };
    let remote = |gated: bool| {
        let seen = Arc::new(AtomicU64::new(0));
        let (tx, rx) = std::sync::mpsc::channel::<Waker>();
        let waker_side = {
            let seen = seen.clone();
            std::thread::spawn(move || {
                let waker = rx.recv().expect("the woken side sends its waker");
                let start = Instant::now();
                for i in 1..N {
                    while seen.load(Ordering::Acquire) < i {
                        std::hint::spin_loop();
                    }
                    waker.wake_by_ref();
                }
                start.elapsed()
            })
        };
        block_on(async move {
            let mut sent = false;
            std::future::poll_fn(|cx| {
                if !sent {
                    sent = true;
                    let waker = if gated {
                        remote_waker(cx.waker())
                    } else {
                        cx.waker().clone()
                    };
                    tx.send(waker).expect("the waking side is there");
                }
                let now = seen.fetch_add(1, Ordering::AcqRel) + 1;
                if now >= N {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
        });
        waker_side.join().expect("the waking side ran")
    };
    for round in 0..3 {
        let per = |d: Duration| d.as_nanos() as f64 / N as f64;
        println!(
            "round {round}: same thread bare {:.1} ns, gated {:.1} ns; other thread bare {:.1} ns, gated {:.1} ns",
            per(local(false)),
            per(local(true)),
            per(remote(false)),
            per(remote(true)),
        );
    }
}

// Two tasks that wake each other forever leave tasks woken after every
// round: `TickWhileHot` polls the driver after each of its rounds and hands
// back to `block_on` after `MAX_ROUNDS`, so a socket read and a timer still
// complete while the pair spins.
#[test]
fn tasks_that_wake_each_other_forever_do_not_hold_off_io_or_timers() {
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::task::Waker;
    use tokio::io::AsyncReadExt;

    block_on(async {
        let wakers: Rc<RefCell<[Option<Waker>; 2]>> = Rc::default();
        let polls = Rc::new(Cell::new(0u64));
        let spinners: Vec<_> = (0..2)
            .map(|me| {
                let (wakers, polls) = (wakers.clone(), polls.clone());
                spawn(std::future::poll_fn(move |cx| {
                    polls.set(polls.get() + 1);
                    let mut wakers = wakers.borrow_mut();
                    wakers[me] = Some(cx.waker().clone());
                    match &wakers[1 - me] {
                        Some(other) => other.wake_by_ref(),
                        None => cx.waker().wake_by_ref(),
                    }
                    Poll::<()>::Pending
                }))
            })
            .collect();

        let listener = TcpListener::bind("127.0.0.1:0".parse().expect("an address"))
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("an address");
        let peer = std::thread::spawn(move || {
            use std::io::Write;
            let mut socket = std::net::TcpStream::connect(addr).expect("connect");
            std::thread::sleep(Duration::from_millis(20));
            socket.write_all(b"ping").expect("write");
        });
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut read = [0u8; 4];
        let started = now();
        stream
            .read_exact(&mut read)
            .await
            .expect("the read completes");
        assert_eq!(&read, b"ping");
        sleep(Duration::from_millis(5)).await;
        assert!(
            now() - started >= Duration::from_millis(5),
            "the timer fired"
        );
        assert!(
            polls.get() > 2 * ticks::MAX_ROUNDS as u64,
            "the pair kept spinning"
        );
        peer.join().expect("the peer wrote");
        drop(spinners);
    });
}

// The future `block_on` runs is woken by a task that ends in a round that
// left another task woken: the driver poll after that round takes the
// notification the wake made, and `block_on` must still poll the future
// again instead of waiting for I/O that never comes.
#[test]
fn a_wake_of_the_main_future_during_the_rounds_is_not_lost() {
    block_on(async {
        for _ in 0..100 {
            let longer = spawn(async {
                for _ in 0..3 {
                    yield_now().await;
                }
            });
            let shorter = spawn(async {
                yield_now().await;
                7
            });
            assert_eq!(shorter.await.expect("the shorter task ends"), 7);
            longer.await.expect("the longer task ends");
        }
    });
}

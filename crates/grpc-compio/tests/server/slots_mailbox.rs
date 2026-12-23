//! Mailboxes of slots, and the bridge between two sets of them.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_channel::oneshot;
use grpc_compio::routing::SlotId;
use grpc_compio::server::{
    Bridged, Call, MailErrorKind, Mailbox, MailboxRef, Server, Service, Slot, SlotBridge,
    SlotContext, SlotHandle, Slots, SlotsHandle,
};
use grpc_compio::{Status, rt};

use super::slot_lanes::ask_at;
use super::slots::{any, end_within, expect_config, set, stop};
use crate::common::placements::{HashPlacement, shard_router};

/// How many messages a mailbox holds.
const CAPACITY: usize = 1024;

const SOON: Duration = Duration::from_secs(5);

/// What happened, in order.
#[derive(Clone, Default)]
pub(super) struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    pub(super) fn add(&self, line: impl Into<String>) {
        self.0.lock().unwrap().push(line.into());
    }

    pub(super) fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }

    /// Waits until `count` things happened.
    pub(super) async fn reach(&self, count: usize) {
        let there = async {
            while self.0.lock().unwrap().len() < count {
                rt::sleep(Duration::from_millis(1)).await;
            }
        };
        rt::timeout(SOON, there).await.expect("they happen");
    }
}

/// Logs what it gets.
struct Logger {
    log: Log,
    calls: RefCell<u32>,
}

enum Command {
    Note(String),
    /// Sets the first flag, and is handled once the second is set.
    Hold(Arc<AtomicBool>, Arc<AtomicBool>),
    /// Mails a note to that slot.
    Forward(u32, String),
    Panic,
}

fn note(text: impl Into<String>) -> Command {
    Command::Note(text.into())
}

impl Logger {
    fn new(log: &Log) -> Self {
        Logger {
            log: log.clone(),
            calls: RefCell::default(),
        }
    }
}

impl Mailbox for Logger {
    type Message = Command;

    async fn on_message(&self, slot: &SlotContext<Self>, message: Command) {
        match message {
            Command::Note(text) => self.log.add(format!("{}:{text}", slot.id())),
            Command::Hold(held, release) => {
                held.store(true, Ordering::Release);
                set(&release).await;
            }
            Command::Forward(to, text) => {
                let _ = slot.mailbox(to).mail(note(text)).await;
            }
            Command::Panic => panic!("as the test asks"),
        }
    }

    async fn stop(&self, slot: &SlotContext<Self>) {
        self.log.add(format!("{}:stop", slot.id()));
    }
}

/// `count` slots with a [`Logger`] each and no server.
fn loggers(count: usize, log: &Log) -> SlotsHandle<Logger> {
    let log = log.clone();
    Slots::new("mail", count)
        .mailbox(move |_slot| Logger::new(&log))
        .serve()
}

fn is_send<T: Send>(value: T) -> T {
    value
}

#[test]
fn messages_come_one_at_a_time_in_each_senders_order() {
    rt::block_on(async {
        let log = Log::default();
        let handle = loggers(3, &log);
        let senders: Vec<_> = ["a", "b"]
            .into_iter()
            .map(|name| {
                let mailbox = handle.mailbox(1);
                // From any thread, off any runtime.
                std::thread::spawn(move || {
                    let mails = is_send(async move {
                        for n in 0..3000 {
                            mailbox.mail(note(format!("{name}{n}"))).await.unwrap();
                        }
                    });
                    rt::block_on(mails);
                })
            })
            .collect();
        for sender in senders {
            sender.join().unwrap();
        }
        // Between slots.
        let forward = Command::Forward(2, "from 0".to_owned());
        handle.mailbox(0).mail(forward).await.unwrap();
        log.reach(6001).await;
        stop(handle).await;
        let lines = log.lines();
        for name in ["1:a", "1:b"] {
            let of_one: Vec<&String> = lines.iter().filter(|l| l.starts_with(name)).collect();
            let sent: Vec<String> = (0..3000).map(|n| format!("{name}{n}")).collect();
            assert!(of_one.into_iter().eq(&sent), "{name} in order");
        }
        assert!(lines.contains(&"2:from 0".to_owned()));
    });
}

/// Fills slot 0's mailbox behind a held message; the flag that releases it.
async fn fill<N>(mailbox: MailboxRef<Command>, of: &SlotsHandle<Logger, N>) -> Arc<AtomicBool> {
    of.ready().await.unwrap();
    let (held, release) = <(Arc<AtomicBool>, Arc<AtomicBool>)>::default();
    let hold = Command::Hold(held.clone(), release.clone());
    mailbox.mail(hold).await.unwrap();
    // It is out of the mailbox once its slot runs it.
    set(&held).await;
    for n in 0..CAPACITY {
        mailbox.try_mail(note(format!("{n}"))).unwrap();
    }
    release
}

#[test]
fn a_full_mailbox_makes_mail_wait_and_try_mail_fail() {
    rt::block_on(async {
        let log = Log::default();
        let handle = loggers(1, &log);
        let mailbox = handle.mailbox(0);
        let release = fill(mailbox.clone(), &handle).await;
        let error = mailbox.try_mail(note("over")).unwrap_err();
        assert_eq!((error.is_full(), error.kind()), (true, MailErrorKind::Full));
        assert_eq!(error.to_string(), "the slot's mailbox is full");
        assert!(matches!(error.into_message(), Command::Note(text) if text == "over"));

        // Dropped while it waits, it sends nothing.
        let dropped = rt::timeout(Duration::from_millis(20), mailbox.mail(note("dropped")));
        assert!(dropped.await.is_err(), "it waits");
        let waits = {
            let mailbox = mailbox.clone();
            rt::spawn(async move { mailbox.mail(note("waited")).await })
        };
        rt::sleep(Duration::from_millis(20)).await;
        release.store(true, Ordering::Release);
        waits.await.unwrap().unwrap();
        stop(handle).await;
        let lines = log.lines();
        assert_eq!(lines.len(), CAPACITY + 2);
        assert_eq!(lines[CAPACITY..], ["0:waited", "0:stop"]);
    });
}

#[test]
fn a_slot_that_stops_hands_waiting_mail_back() {
    rt::block_on(async {
        let log = Log::default();
        let handle = loggers(1, &log);
        let mailbox = handle.mailbox(0);
        let release = fill(mailbox.clone(), &handle).await;
        let waits = {
            let mailbox = mailbox.clone();
            rt::spawn(async move { mailbox.mail(note("back")).await })
        };
        rt::sleep(Duration::from_millis(20)).await;
        handle.shutdown();
        let error = rt::timeout(SOON, waits)
            .await
            .expect("it ends while the slot still handles a message")
            .unwrap()
            .unwrap_err();
        assert!(!error.is_full());
        assert_eq!(error.to_string(), "the slot has stopped");
        assert!(matches!(error.into_message(), Command::Note(text) if text == "back"));
        release.store(true, Ordering::Release);
        end_within(handle, SOON).await.unwrap();
        // What was in the mailbox was handled, and the ref outlives it all.
        assert_eq!(log.lines().len(), CAPACITY + 1);
        assert!(mailbox.mail(note("late")).await.is_err());
        assert!(mailbox.try_mail(note("late")).is_err());
    });
}

#[test]
fn mail_to_no_slot_fails() {
    rt::block_on(async {
        let handle = loggers(2, &Log::default());
        let error = handle.mailbox(SlotId::new(2)).mail(note("")).await;
        assert!(error.unwrap_err().to_string().contains("no slot"));
        stop(handle).await;
    });
}

#[test]
fn a_mailbox_that_fails_or_panics_stops_all() {
    rt::block_on(async {
        let log = Log::default();
        let handle = loggers(3, &log);
        handle.ready().await.unwrap();
        handle.mailbox(1).mail(Command::Panic).await.unwrap();
        let ended = end_within(handle, SOON).await.unwrap_err();
        assert_eq!(ended.to_string(), "slot mail-1 panicked");
        let mut lines = log.lines();
        lines.sort();
        assert_eq!(lines, ["0:stop", "2:stop"]);

        let handle = Slots::new("mail", 2)
            .mailbox(|slot| async move {
                if slot.id().get() == 1 {
                    Err("no disk")?;
                }
                Ok(Logger::new(&Log::default()))
            })
            .serve();
        let ended = end_within(handle, SOON).await.unwrap_err();
        assert_eq!(ended.to_string(), "no disk");
    });
}

/// A closure that panics while another slot's task waits to mail its slot:
/// the slots stop with the error, and the process lives on.
#[test]
fn a_panic_with_mail_waiting_is_an_error() {
    rt::block_on(async {
        let log = Log::default();
        let panics = Arc::new(AtomicBool::new(false));
        let now = panics.clone();
        let handle = Slots::new("mail", 2)
            .mailbox(move |slot| {
                let (log, now) = (log.clone(), now.clone());
                async move {
                    if slot.id().get() == 1 {
                        set(&now).await;
                        panic!("as the test asks");
                    }
                    Ok(Logger::new(&log))
                }
            })
            .serve();
        let to = handle.mailbox(1);
        for _ in 0..CAPACITY {
            to.try_mail(note("queued")).unwrap();
        }
        let forward = Command::Forward(1, "waits".to_owned());
        handle.mailbox(0).mail(forward).await.unwrap();
        let waits = rt::spawn(async move { to.mail(note("waits too")).await });
        rt::sleep(Duration::from_millis(50)).await;
        panics.store(true, Ordering::Release);
        assert!(waits.await.unwrap().is_err());
        assert!(end_within(handle, SOON).await.is_err());
    });
}

/// Answers in the message, as applications do: there is no reply of our own.
struct Answers;

enum Question {
    Hold(Arc<AtomicBool>),
    Panic,
    Ask(oneshot::Sender<u32>),
}

impl Mailbox for Answers {
    type Message = Question;

    async fn on_message(&self, slot: &SlotContext<Self>, question: Question) {
        match question {
            Question::Hold(release) => set(&release).await,
            Question::Panic => panic!("as the test asks"),
            Question::Ask(answer) => {
                let _ = answer.send(slot.id().get());
            }
        }
    }
}

/// Five questions in slot 0's mailbox, behind `first`.
async fn asked(first: Question) -> (SlotsHandle<Answers>, Vec<oneshot::Receiver<u32>>) {
    let handle = Slots::new("asked", 2).mailbox(|_slot| Answers).serve();
    handle.ready().await.unwrap();
    handle.mailbox(0).mail(first).await.unwrap();
    let mut answers = Vec::new();
    for _ in 0..5 {
        let (answer, answered) = oneshot::channel();
        // Refused, by a slot that has failed already: dropped here.
        let _ = handle.mailbox(0).mail(Question::Ask(answer)).await;
        answers.push(answered);
    }
    (handle, answers)
}

/// Who awaits an answer from a slot that stops without giving it gets an
/// error, not a wait for ever: the messages left are dropped.
#[test]
fn a_question_a_stopped_slot_did_not_answer_is_dropped() {
    rt::block_on(async {
        async fn none_come(answers: Vec<oneshot::Receiver<u32>>) {
            for answered in answers {
                let answer = rt::timeout(Duration::from_secs(10), answered).await;
                assert!(answer.expect("the wait ends").is_err());
            }
        }

        // It panics with them in its mailbox.
        let (handle, answers) = asked(Question::Panic).await;
        none_come(answers).await;
        assert!(end_within(handle, SOON).await.is_err());

        // Another slot fails while this one is held up.
        let (handle, answers) = asked(Question::Hold(Arc::default())).await;
        handle.mailbox(1).mail(Question::Panic).await.unwrap();
        none_come(answers).await;
        // The held message is dropped, once the slot had its time.
        assert!(end_within(handle, SOON * 2).await.is_err());

        // A shutdown whose grace runs out.
        let (handle, answers) = asked(Question::Hold(Arc::default())).await;
        handle.shutdown_with_grace(Duration::from_millis(50));
        none_come(answers).await;
        end_within(handle, SOON).await.unwrap();

        // Asked too late.
        let handle = Slots::new("asked", 1).mailbox(|_slot| Answers).serve();
        let mailbox = handle.mailbox(0);
        stop(handle).await;
        let (answer, answered) = oneshot::channel();
        assert!(mailbox.mail(Question::Ask(answer)).await.is_err());
        none_come(vec![answered]).await;

        // A shutdown without one answers them first.
        let release = Arc::new(AtomicBool::new(false));
        let (handle, answers) = asked(Question::Hold(release.clone())).await;
        handle.shutdown();
        release.store(true, Ordering::Release);
        for answered in answers {
            assert_eq!(answered.await, Ok(0));
        }
        end_within(handle, SOON).await.unwrap();
    });
}

/// Counts calls in its slot's own [`Logger`], and once told to go on, mails
/// slot 1 a note.
struct Counts {
    slot: SlotContext<Logger>,
    called: Arc<AtomicBool>,
    go_on: Arc<AtomicBool>,
}

impl Service for Counts {
    async fn call(&self, _call: Call) -> Status {
        *self.slot.local().calls.borrow_mut() += 1;
        let count = *self.slot.local().calls.borrow();
        self.called.store(true, Ordering::Release);
        set(&self.go_on).await;
        self.slot.local().log.add("call");
        let text = note("from a call");
        match self.slot.mailbox(1).mail(text).await {
            Ok(()) => Status::ok(count.to_string()),
            Err(error) => Status::unavailable(error.to_string()),
        }
    }
}

/// A slot's mailbox starts before its servers and stops after every slot's:
/// a call still running on slot 0 mails slot 1, whose servers are done.
#[test]
fn mailboxes_outlive_the_servers_of_every_slot() {
    rt::block_on(async {
        let log = Log::default();
        let (called, go_on) = <(Arc<AtomicBool>, Arc<AtomicBool>)>::default();
        let shared = (log.clone(), called.clone(), Arc::clone(&go_on));
        let of_mailbox = log.clone();
        let handle = Slots::new("api", 2)
            .mailbox(move |slot| {
                of_mailbox.add(format!("{}:mailbox", slot.id()));
                Logger::new(&of_mailbox)
            })
            .add_server(move |slot| {
                shared.0.add(format!("{}:server", slot.id()));
                Server::builder()
                    .listen(any())
                    .route_by(HashPlacement::new(2), shard_router)
                    .fallback(Counts {
                        slot,
                        called: shared.1.clone(),
                        go_on: shared.2.clone(),
                    })
            })
            .serve();
        handle.ready().await.unwrap();
        for slot in 0..2 {
            let of_slot = format!("{slot}:");
            let lines = log.lines();
            let mut lines = lines.iter().filter(|line| line.starts_with(&of_slot));
            assert_eq!(lines.next(), Some(&format!("{slot}:mailbox")));
            assert_eq!(lines.next(), Some(&format!("{slot}:server")));
        }
        let addr = handle.local_addrs()[0];
        let call = rt::spawn(async move { ask_at(addr, 0, None).await });
        set(&called).await;
        handle.shutdown();
        rt::sleep(Duration::from_millis(100)).await;
        go_on.store(true, Ordering::Release);
        assert_eq!(call.await.unwrap().message(), "1");
        end_within(handle, SOON).await.unwrap();
        let last = log.lines().split_off(4);
        assert_eq!(last[0], "call");
        // Slot 0 may stop while slot 1 handles the message.
        let of_1: Vec<_> = last.iter().filter(|line| line.starts_with("1:")).collect();
        assert_eq!(of_1, ["1:from a call", "1:stop"]);
        assert!(last.contains(&"0:stop".to_owned()));
    });
}

// Two sets.

struct Echo {
    back: MailboxRef<Command>,
}

impl Mailbox for Echo {
    type Message = String;

    async fn on_message(&self, _slot: &SlotContext<Self>, text: String) {
        // Fails once the other set has stopped.
        let _ = self.back.mail(note(format!("echo {text}"))).await;
    }
}

/// Without a bridge, the set started second is given the first's refs.
#[test]
fn two_sets_mail_each_other_through_refs() {
    rt::block_on(async {
        let log = Log::default();
        let first = loggers(2, &log);
        first.ready().await.unwrap();
        let back = first.mailbox(1);
        let second = Slots::new("echo", 2)
            .mailbox(move |_slot| Echo { back: back.clone() })
            .serve();
        second.ready().await.unwrap();
        second.mailbox(0).mail("hello".to_owned()).await.unwrap();
        log.reach(1).await;
        assert_eq!(log.lines(), ["1:echo hello"]);
        // The ref doesn't keep the first set running, nor does its end stop
        // the second.
        stop(first).await;
        second.mailbox(1).mail("anyone?".to_owned()).await.unwrap();
        stop(second).await;
        assert_eq!(log.lines().len(), 3);
    });
}

/// Decides where shards live, and remembers what the data slots tell it.
struct Control {
    opened: RefCell<HashMap<u64, SlotId>>,
    log: Log,
}

enum Event {
    Assign(u64, u32),
    Opened(u64, SlotId),
}

impl Mailbox for Control {
    type Message = Event;

    async fn on_message(&self, slot: &SlotContext<Self>, event: Event) {
        match event {
            Event::Assign(shard, to) => {
                let sent = slot.bridge().mailbox(to).mail(Open(shard)).await;
                if let Err(error) = sent {
                    self.log.add(format!("shard {shard}: {error}"));
                }
            }
            Event::Opened(shard, by) => {
                self.opened.borrow_mut().insert(shard, by);
                self.log.add(format!("shard {shard} on {by}"));
            }
        }
    }
}

impl Bridged for Control {
    type Peer = Shards;
}

struct Open(u64);

#[derive(Default)]
struct Shards;

impl Mailbox for Shards {
    type Message = Open;

    async fn on_message(&self, slot: &SlotContext<Self>, Open(shard): Open) {
        let opened = Event::Opened(shard, slot.id());
        let _ = slot.bridge().mailbox(0).mail(opened).await;
    }
}

impl Bridged for Shards {
    type Peer = Control;
}

type Link = SlotBridge<Control, Shards>;

fn control(link: &Link, log: &Log) -> SlotHandle<Control> {
    let log = log.clone();
    Slot::new("control")
        .mailbox(|_slot| Control {
            opened: RefCell::default(),
            log,
        })
        .bridge(link)
        .serve()
}

fn data(link: &Link) -> SlotsHandle<Shards> {
    Slots::new("data", 4)
        .mailbox(|_slot| Shards)
        .bridge(link)
        .serve()
}

#[test]
fn a_bridge_joins_two_sets_in_either_order() {
    rt::block_on(async {
        for control_first in [true, false] {
            let log = Log::default();
            let link = Link::new();
            let assign = Event::Assign(7, 2);
            let (control, data) = if control_first {
                let control = control(&link, &log);
                // Waits for the data slots, which aren't there.
                control.mailbox().mail(assign).await.unwrap();
                rt::sleep(Duration::from_millis(50)).await;
                assert_eq!(log.lines(), Vec::<String>::new());
                (control, data(&link))
            } else {
                let data = data(&link);
                rt::sleep(Duration::from_millis(20)).await;
                let control = control(&link, &log);
                control.mailbox().mail(assign).await.unwrap();
                (control, data)
            };
            log.reach(1).await;
            assert_eq!(log.lines(), ["shard 7 on 2"]);
            // Either side stops alone.
            if control_first {
                stop(data).await;
                let gone = Event::Assign(8, 1);
                control.mailbox().mail(gone).await.unwrap();
                log.reach(2).await;
                assert_eq!(log.lines()[1], "shard 8: the slot has stopped");
                stop(control).await;
            } else {
                stop(control).await;
                data.mailbox(3).mail(Open(9)).await.unwrap();
                stop(data).await;
            }
        }
    });
}

/// Mail that waits for a side that never starts doesn't hold a shutdown up.
#[test]
fn a_side_stops_though_the_other_never_starts() {
    rt::block_on(async {
        let log = Log::default();
        let control = control(&Link::new(), &log);
        let assign = Event::Assign(7, 2);
        control.mailbox().mail(assign).await.unwrap();
        // Stopped before its mailbox is made, it would drop the message.
        control.ready().await.unwrap();
        stop(control).await;
        assert!(log.lines()[0].contains("hasn't started"));
    });
}

/// Tells slot 2 of the other side something, then has its slot 0 tell slot 2
/// something too.
struct Tells;

impl Mailbox for Tells {
    type Message = u32;

    async fn on_message(&self, slot: &SlotContext<Self>, round: u32) {
        let first = note(format!("first {round}"));
        slot.bridge().mailbox(2).mail(first).await.unwrap();
        let second = Command::Forward(2, format!("second {round}"));
        slot.bridge().mailbox(0).mail(second).await.unwrap();
    }
}

impl Bridged for Tells {
    type Peer = Logger;
}

impl Bridged for Logger {
    type Peer = Tells;
}

/// One order for all senders: what control mailed to slot 2 comes before
/// what slot 0 mails there because of a later message from control.
#[test]
fn mail_that_went_in_first_is_handled_first_whoever_sent_it() {
    rt::block_on(async {
        const ROUNDS: u32 = 300;
        let log = Log::default();
        let link = SlotBridge::<Tells, Logger>::new();
        let of_data = log.clone();
        let data = Slots::new("data", 3)
            .mailbox(move |_slot| Logger::new(&of_data))
            .bridge(&link)
            .serve();
        let control = Slot::new("control")
            .mailbox(|_slot| Tells)
            .bridge(&link)
            .serve();
        for round in 0..ROUNDS {
            control.mailbox().mail(round).await.unwrap();
        }
        log.reach(2 * ROUNDS as usize).await;
        let lines = log.lines();
        let at = |line: String| lines.iter().position(|other| *other == line).unwrap();
        for round in 0..ROUNDS {
            let first = at(format!("2:first {round}"));
            assert!(first < at(format!("2:second {round}")), "round {round}");
        }
        stop(control).await;
        stop(data).await;
    });
}

#[test]
fn a_bridge_has_two_sides() {
    rt::block_on(async {
        let link = Link::new();
        let (one, two) = (data(&link), data(&link));
        expect_config(end_within(two, SOON).await, "on that side already");
        let control = control(&link, &Log::default());
        control.ready().await.unwrap();
        stop(control).await;
        stop(one).await;
    });
}

/// A set may take the place of one that ended, or that never started; the
/// other side's refs reach it.
#[test]
fn a_set_takes_the_place_of_one_that_ended() {
    rt::block_on(async {
        let (link, log) = (Link::new(), Log::default());
        for name in ["", "a\0b"] {
            let failed = Slots::new(name, 2).mailbox(|_slot| Shards).bridge(&link);
            expect_config(end_within(failed.serve(), SOON).await, "name");
        }
        let none = Slots::new("data", 0).mailbox(|_slot| Shards).bridge(&link);
        expect_config(end_within(none.serve(), SOON).await, "at least one slot");
        let lost = Slots::new("data", 2)
            .mailbox(|slot| match slot.id().get() {
                0 => Ok(Shards),
                _ => Err("no disk"),
            })
            .bridge(&link);
        end_within(lost.serve(), SOON)
            .await
            .unwrap_err()
            .to_string();

        let control = control(&link, &log);
        // Control's answer to one more shard assigned to slot 2.
        let shard = Cell::new(0);
        let assigned = async || {
            shard.set(shard.get() + 1);
            let assign = Event::Assign(shard.get(), 2);
            control.mailbox().mail(assign).await.unwrap();
            log.reach(shard.get() as usize).await;
            log.lines().pop().unwrap()
        };
        for _ in 0..3 {
            let data = data(&link);
            assert_eq!(assigned().await, format!("shard {} on 2", shard.get()));
            stop(data).await;
            // Until another starts, the side has stopped.
            let gone = format!("shard {}: the slot has stopped", shard.get() + 1);
            assert_eq!(assigned().await, gone);
        }
        // The other side may be replaced as well.
        let data = data(&link);
        stop(control).await;
        let control = self::control(&link, &log);
        let before = log.lines().len();
        data.mailbox(3).mail(Open(99)).await.unwrap();
        log.reach(before + 1).await;
        assert_eq!(log.lines().pop().unwrap(), "shard 99 on 3");
        stop(data).await;
        stop(control).await;
    });
}

/// The handle of a set that ended may be awaited late: that doesn't push
/// out the set that took its place.
#[test]
fn an_ended_set_leaves_the_one_after_it_alone() {
    rt::block_on(async {
        let (link, log) = (Link::new(), Log::default());
        let old = data(&link.clone());
        old.ready().await.unwrap();
        old.shutdown();
        // Its side is free once its last slot ended.
        let new = async {
            loop {
                let next = data(&link);
                if next.ready().await.is_ok() {
                    return [next];
                }
                rt::sleep(Duration::from_millis(1)).await;
            }
        };
        let [new] = rt::timeout(SOON, new).await.expect("the side is freed");
        end_within(old, SOON).await.unwrap();
        // Still taken.
        expect_config(end_within(data(&link), SOON).await, "on that side already");
        let control = control(&link, &log);
        control.mailbox().mail(Event::Assign(7, 2)).await.unwrap();
        log.reach(1).await;
        assert_eq!(log.lines(), ["shard 7 on 2"]);
        stop(control).await;
        stop(new).await;
    });
}

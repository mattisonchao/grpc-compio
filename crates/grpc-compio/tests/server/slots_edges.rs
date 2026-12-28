//! Corners of `Slots`, `Slot` and their mailboxes: closures added before the
//! mailbox, mailboxes that end badly, what the types print, and servers that
//! end by themselves.

use std::time::Duration;

use grpc_compio::server::{
    Bridged, Listener, ListenerOptions, Mailbox, Router, Server, Slot, SlotBridge, SlotContext,
    Slots,
};
use grpc_compio::transport::Error;
use grpc_compio::{BoxError, rt};

use super::slot_lanes::ask_at;
use super::slots::{any, end_within, expect_config, labeled, stop};
use super::slots_mailbox::Log;

const SOON: Duration = Duration::from_secs(5);

/// How a mailbox stops.
#[derive(Clone, Copy)]
enum Stops {
    AtOnce,
    Never,
    Panics,
}

struct Numbers(Stops, Log);

impl Mailbox for Numbers {
    type Message = u32;

    async fn on_message(&self, _slot: &SlotContext<Self>, message: u32) {
        self.1.add(message.to_string());
    }

    async fn stop(&self, _slot: &SlotContext<Self>) {
        match self.0 {
            Stops::AtOnce => self.1.add("stopped"),
            Stops::Never => std::future::pending().await,
            Stops::Panics => panic!("stop fails"),
        }
    }
}

struct Silent;

impl Mailbox for Silent {
    type Message = ();

    async fn on_message(&self, _slot: &SlotContext<Self>, (): ()) {}
}

impl Bridged for Numbers {
    type Peer = Silent;
}

impl Bridged for Silent {
    type Peer = Numbers;
}

fn mailbox(stops: Stops, log: &Log) -> impl Fn(SlotContext) -> Numbers + Send + Sync + use<> {
    let log = log.clone();
    move |_slot| Numbers(stops, log.clone())
}

/// A server added before the mailbox gets a slot without one, and serves
/// beside those added after.
#[test]
fn servers_may_be_added_before_the_mailbox() {
    rt::block_on(async {
        let log = Log::default();
        let slots = Slots::new("api", 2)
            .add_server(|slot: SlotContext| labeled(&slot, "before", any()))
            .mailbox(mailbox(Stops::AtOnce, &log))
            .add_server(|slot| labeled(&slot, "after", any()))
            .serve();
        let make = mailbox(Stops::AtOnce, &log);
        let slot = Slot::new("one")
            .add_server(|slot: SlotContext| labeled(&slot, "before", any()))
            .mailbox(move |slot| Ok::<_, BoxError>(make(slot)))
            .add_server(|slot| labeled(&slot, "after", any()))
            .serve();
        slots.ready().await.unwrap();
        slot.ready().await.unwrap();
        for addrs in [slots.local_addrs(), slot.local_addrs()] {
            for (addr, name) in addrs.into_iter().zip(["before", "after"]) {
                let answer = ask_at(addr, 0, None).await;
                assert_eq!(answer.message(), format!("0/{name}"));
            }
        }
        stop(slots).await;
        stop(slot).await;
        assert_eq!(log.lines(), ["stopped"; 3]);
    });
}

/// A `stop` that panics is a failure; one that never returns is dropped
/// after the grace.
#[test]
fn a_mailbox_may_stop_badly() {
    rt::block_on(async {
        let slots = Slots::new("api", 2)
            .mailbox(mailbox(Stops::Panics, &Log::default()))
            .serve();
        slots.ready().await.unwrap();
        slots.shutdown();
        let error = end_within(slots, SOON).await.unwrap_err().to_string();
        assert!(error.contains("panicked"), "{error}");

        let slots = Slots::new("api", 2)
            .mailbox(mailbox(Stops::Never, &Log::default()))
            .serve();
        slots.ready().await.unwrap();
        slots.shutdown_with_grace(Duration::from_millis(50));
        end_within(slots, SOON).await.unwrap();
    });
}

/// Once every server ended by itself, the mailboxes stop and the slots end.
#[test]
fn slots_end_when_their_servers_do() {
    rt::block_on(async {
        let log = Log::default();
        let slots = Slots::new("api", 2)
            .mailbox(mailbox(Stops::AtOnce, &log))
            .add_server(|slot| {
                let none = futures_util::stream::empty::<std::io::Result<rt::TcpStream>>();
                labeled_on(&slot, Listener::from_incoming(none))
            })
            .serve();
        end_within(slots, SOON).await.unwrap();
        assert_eq!(log.lines(), ["stopped"; 2]);
    });
}

fn labeled_on<M>(slot: &SlotContext<M>, listener: Listener) -> Router {
    Server::builder()
        .listener(listener)
        .route_by(
            crate::common::placements::HashPlacement::new(slot.count()),
            crate::common::placements::shard_router,
        )
        .fallback(crate::bridge::Labeled(String::new()))
}

/// A closure's transport error comes back as it is, not wrapped.
#[test]
fn a_closures_transport_error_is_kept() {
    rt::block_on(async {
        let slots = Slots::new("api", 1)
            .add_server(|_slot| Err::<Router, _>(Error::Config("no shard map".to_owned())))
            .serve();
        expect_config(end_within(slots, SOON).await, "no shard map");
    });
}

/// A server has one place to accept from, the same on every slot, and one
/// listener serves one server.
#[test]
fn listeners_that_cannot_work_are_config_errors() {
    rt::block_on(async {
        let listener = || async { Listener::bind(any(), ListenerOptions::new()).await.unwrap() };
        let slot = Slot::new("one")
            .add_server(
                move |slot| async move { Ok(labeled_on(&slot, listener().await).listen(any())) },
            )
            .serve();
        expect_config(end_within(slot, SOON).await, "not both");

        let slots = Slots::new("api", 2)
            .add_server(move |slot| async move {
                Ok(match slot.id().get() {
                    0 => labeled_on(&slot, listener().await),
                    _ => labeled(&slot, "", any()),
                })
            })
            .serve();
        let error = end_within(slots, SOON).await.unwrap_err().to_string();
        assert!(error.contains("a listener of its own"), "{error}");

        // The clone has the same listener, which one server takes.
        let server = Server::builder().listener(listener().await);
        assert!(format!("{server:?}").contains("given"), "{server:?}");
        let (mut one, mut two) = (server.clone(), server);
        let one = one.fallback(crate::bridge::Labeled(String::new()));
        one.serve_with_shutdown(async {}).await.unwrap();
        assert!(format!("{two:?}").contains("taken"), "{two:?}");
        let two = two.fallback(crate::bridge::Labeled(String::new()));
        expect_config(two.serve().await, "listener");
    });
}

/// Another process's server on the port, with `SO_REUSEPORT` as the slots
/// set it: the slots would join its group and split its connections, so
/// the start fails instead.
#[cfg(unix)]
#[test]
fn a_port_another_server_listens_on_fails_the_start() {
    rt::block_on(async {
        let other =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        other.set_reuse_address(true).unwrap();
        other.set_reuse_port(true).unwrap();
        other.bind(&any().into()).unwrap();
        other.listen(16).unwrap();
        let addr = other.local_addr().unwrap().as_socket().unwrap();
        let slots = Slots::new("api", 2)
            .add_server(move |slot| labeled(&slot, "A", addr))
            .serve();
        match end_within(slots, SOON).await {
            Err(Error::Bind { addr: at, source }) => {
                assert_eq!(at, addr);
                assert_eq!(source.kind(), std::io::ErrorKind::AddrInUse, "{source}");
                assert!(source.to_string().contains("SO_REUSEPORT"), "{source}");
            }
            ended => panic!("expected Error::Bind, got {ended:?}"),
        }
    });
}

/// An address no interface of this machine has fails the start, whether the
/// port is asked for or left to the system.
#[test]
fn an_address_of_another_machine_fails_the_start() {
    rt::block_on(async {
        for port in [0, 4000] {
            // TEST-NET-1: no machine has it.
            let addr = std::net::SocketAddr::from(([192, 0, 2, 1], port));
            let slots = Slots::new("api", 2)
                .add_server(move |slot| labeled(&slot, "A", addr))
                .serve();
            match end_within(slots, SOON).await {
                Err(Error::Bind { addr: at, source }) => {
                    assert_eq!(at, addr);
                    let kind = source.kind();
                    assert_eq!(kind, std::io::ErrorKind::AddrNotAvailable, "{source}");
                }
                ended => panic!("expected Error::Bind, got {ended:?}"),
            }
        }
    });
}

/// What the types print, and the reasons mail fails for.
#[test]
fn mail_says_where_it_goes_and_why_not() {
    rt::block_on(async {
        let log = Log::default();
        let link = SlotBridge::<Numbers, Silent>::default();
        assert!(format!("{link:?}").contains("joined: 0"));
        let of_slot = log.clone();
        let slots = Slots::new("api", 1)
            .mailbox(mailbox(Stops::AtOnce, &log))
            .bridge(&link)
            .add_server(move |slot| {
                let far = slot.bridge().mailbox(0);
                let late = far.clone().try_mail(()).unwrap_err();
                of_slot.add(format!("{slot:?} {:?} {far:?}", slot.bridge()));
                of_slot.add(late.to_string());
                labeled(&slot, "A", any())
            })
            .serve();
        slots.ready().await.unwrap();
        assert!(format!("{link:?}").contains("joined: 1"));
        let mine = slots.mailbox(0);
        let nobody = slots.mailbox(1);
        assert!(format!("{mine:?}").contains("api-0"), "{mine:?}");
        assert!(format!("{nobody:?}").contains("NoSlot"), "{nobody:?}");
        let error = nobody.clone().try_mail(1).unwrap_err();
        assert_eq!(format!("{error:?}"), "MailError(NoSlot)");
        assert_eq!((error.is_full(), error.into_message()), (false, 1));
        stop(slots).await;
        let error = mine.try_mail(2).unwrap_err();
        assert_eq!(error.to_string(), "the slot has stopped");
        let lines = log.lines();
        assert!(lines[0].contains("slot 0 across the bridge"), "{lines:?}");
        assert!(lines[1].contains("hasn't started"), "{lines:?}");

        // Without a bridge, there is no other side.
        let of_slot = log.clone();
        let alone = Slot::new("alone")
            .mailbox(|_slot| Silent)
            .add_server(move |slot| {
                let error = slot.bridge().mailbox(0).try_mail(1).unwrap_err();
                of_slot.add(error.to_string());
                labeled(&slot, "A", any())
            })
            .serve();
        alone.ready().await.unwrap();
        stop(alone).await;
        let last = log.lines().pop().unwrap();
        assert!(last.contains("joined no SlotBridge"), "{last}");
    });
}

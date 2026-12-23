//! `HttpServer` on slots: several slots on one HTTP port, a service that
//! asks its slot's mailbox, and an HTTP server beside a gRPC one on a slot.
//! On compio.

use std::collections::HashSet;

use futures_channel::oneshot;
use grpc_compio::rt;
use grpc_compio::server::{HttpBody, HttpServer, Mailbox, MailboxRef, Slot, SlotContext, Slots};
use http::{Request, Response, StatusCode};

use super::http_server::{exchange, get};
use super::slot_lanes::ask_at;
use super::slots::{any, labeled, stop};

/// Answers with the id of the slot it serves on.
fn slot_id<M>(slot: &SlotContext<M>) -> HttpServer {
    let id = slot.id().get();
    HttpServer::builder()
        .listen(any())
        .add_service("/slot", async move |_: Request<HttpBody>| {
            Response::new(HttpBody::from(id.to_string()))
        })
}

#[test]
fn several_slots_share_one_http_port() {
    rt::block_on(async {
        let handle = Slots::new("http", 4)
            .add_server(|slot| slot_id(&slot))
            .serve();
        handle.ready().await.unwrap();
        let addrs = handle.local_addrs();
        assert_eq!(addrs.len(), 1, "{addrs:?}");
        let mut answered = HashSet::new();
        for _ in 0..64 {
            let answer = exchange(addrs[0], &get("/slot")).await;
            assert_eq!(answer.status(), 200);
            answered.insert(answer.text().to_owned());
        }
        // Only Linux spreads SO_REUSEPORT connections over the sockets;
        // elsewhere one slot may take them all.
        if cfg!(target_os = "linux") {
            assert!(
                answered.len() > 1,
                "one slot took every connection: {answered:?}"
            );
        }
        assert!(answered.iter().all(|id| id.parse::<u32>().unwrap() < 4));
        stop(handle).await;
    });
}

/// Counts what it is asked.
#[derive(Default)]
struct Counter(std::cell::Cell<u64>);

impl Mailbox for Counter {
    type Message = oneshot::Sender<u64>;

    async fn on_message(&self, _slot: &SlotContext<Self>, answer: oneshot::Sender<u64>) {
        self.0.set(self.0.get() + 1);
        let _ = answer.send(self.0.get());
    }
}

/// Asks the slot's [`Counter`] and answers with its count.
struct Count(MailboxRef<oneshot::Sender<u64>>);

impl grpc_compio::server::HttpService for Count {
    async fn call(&self, _request: Request<HttpBody>) -> Response<HttpBody> {
        let (answer, answered) = oneshot::channel();
        if self.0.mail(answer).await.is_err() {
            let mut busy = Response::new(HttpBody::empty());
            *busy.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
            return busy;
        }
        let count = answered.await.unwrap_or_default();
        Response::new(HttpBody::from(count.to_string()))
    }
}

#[test]
fn a_service_asks_its_slots_mailbox() {
    rt::block_on(async {
        let handle = Slot::new("control")
            .mailbox(|_slot| Counter::default())
            .add_server(|slot| {
                let mailbox = slot.mailbox(slot.id());
                HttpServer::builder()
                    .listen(any())
                    .add_service("/count", Count(mailbox))
            })
            .serve();
        handle.ready().await.unwrap();
        let addr = handle.local_addrs()[0];
        for expected in ["1", "2", "3"] {
            assert_eq!(exchange(addr, &get("/count")).await.text(), expected);
        }
        handle.shutdown();
        rt::timeout(std::time::Duration::from_secs(5), handle)
            .await
            .expect("the slot ends")
            .unwrap();
    });
}

/// A gRPC server and an HTTP server on one slot: each on its port, and
/// they stop together.
#[test]
fn grpc_and_http_serve_side_by_side() {
    rt::block_on(async {
        let handle = Slots::new("control", 2)
            .add_server(|slot| labeled(&slot, "grpc", any()))
            .add_server(|slot| slot_id(&slot))
            .serve();
        handle.ready().await.unwrap();
        let addrs = handle.local_addrs();
        assert_eq!(addrs.len(), 2, "{addrs:?}");
        assert_eq!(ask_at(addrs[0], 1, None).await.message(), "1/grpc");
        assert_eq!(exchange(addrs[1], &get("/slot")).await.status(), 200);
        stop(handle).await;
    });
}

/// A path added twice fails the slots before any port opens.
#[test]
fn a_config_error_fails_the_slots() {
    rt::block_on(async {
        let handle = Slots::new("http", 2)
            .add_server(|_slot| {
                HttpServer::builder()
                    .listen(any())
                    .add_service("/a", async |_: Request<HttpBody>| {
                        Response::new(HttpBody::empty())
                    })
                    .add_service("/a", async |_: Request<HttpBody>| {
                        Response::new(HttpBody::empty())
                    })
            })
            .serve();
        let ended = rt::timeout(std::time::Duration::from_secs(5), handle)
            .await
            .unwrap();
        super::slots::expect_config(ended, "has a service already");
    });
}

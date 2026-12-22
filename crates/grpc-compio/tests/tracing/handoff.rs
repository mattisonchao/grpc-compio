//! Calls handed to another slot nest under their span, and a call dropped while opening ends its span.

use super::*;

// Slot routing: a call handed to another slot.

struct Handed;

impl NamedService for Handed {
    const NAME: &'static str = "test.Handed";
}

impl Service for Handed {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(Codec::default())
            .unary(call, |req| async move {
                tracing::info!("handed handler");
                Ok(Response::new(req.into_inner()))
            })
            .await
    }
}

/// Every key belongs to slot 1; with `miss`, each lookup misses and
/// resolving says so.
#[derive(Clone, Copy)]
struct AllOnOne {
    miss: bool,
}

impl Placement for AllOnOne {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        if self.miss {
            Lookup::Miss
        } else {
            Lookup::Slot(SlotId::new(1))
        }
    }

    fn resolve(
        &self,
        _key: RouteKey,
        _req: &RouteRequest<'_>,
    ) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> {
        Box::pin(async {
            rt::sleep(Duration::from_millis(1)).await;
            Some(SlotId::new(1))
        })
    }
}

fn key(_req: &RouteRequest<'_>) -> Route {
    Route::Key(RouteKey::from(0))
}

#[test]
fn handed_call_nests_under_its_span() {
    handed_call_nests(AllOnOne { miss: false });
}

/// Also when the accepting slot awaited the placement first.
#[test]
fn resolved_handed_call_nests_under_its_span() {
    handed_call_nests(AllOnOne { miss: true });
}

fn handed_call_nests(placement: AllOnOne) {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let (handle, addrs) = common::on_own_ports(2, move |_slot| {
                Server::builder()
                    .route_by(placement, key)
                    .add_service(Handed)
            })
            .await;

            // Accepted on slot 0, run on slot 1.
            let c = client(addrs[0]);
            c.unary(Request::new(num(3)), "/test.Handed/Echo", Codec::default())
                .await
                .unwrap();
            let (call_id, call) = cap.call("grpc.server", "test.Handed/Echo").await;
            assert_eq!(field(&call, "grpc.code"), "Ok");
            let handler = cap.events("handed handler");
            assert_eq!(handler.len(), 1);
            assert_eq!(handler[0].span, Some(call_id));
            // Its parent is the connection, on the accepting slot.
            let conn = cap.span(call.parent.expect("a parent"));
            assert_eq!(conn.name, "grpc.server.connection");
            assert_eq!(field(&conn, "local"), addrs[0].to_string());

            c.inner().close();
            common::stop_slots(handle).await;
        }
    });
}

/// A client call dropped while it is still opening (waiting for a
/// connection) ends its span CANCELLED.
#[test]
fn a_call_dropped_while_opening_ends_its_span() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let addr = server.addr;
            server.shutdown().await;
            let c = client(addr);
            let mut request = Request::new(num(1));
            request.set_wait_for_ready(true);
            let call = c.unary(request, "/test.Traced/Echo", Codec::default());
            assert!(rt::timeout(Duration::from_millis(200), call).await.is_err());
            let (_, span) = cap.call("grpc.client", "test.Traced/Echo").await;
            assert_eq!(field(&span, "grpc.code"), "Cancelled");
            c.inner().close();
        }
    });
}

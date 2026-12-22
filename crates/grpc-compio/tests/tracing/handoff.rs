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

    fn resolve(&self, _key: RouteKey) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> {
        Box::pin(async {
            rt::sleep(Duration::from_millis(1)).await;
            Some(SlotId::new(1))
        })
    }
}

fn key(_req: &RouteRequest<'_>) -> Route {
    Route::Key(RouteKey::from(0))
}

/// Serves as `slot` on a listener of its own, until `stop`.
async fn serve_slot(
    slot: Slot,
    placement: AllOnOne,
    addr: Arc<Mutex<Option<SocketAddr>>>,
    stop: Arc<Mutex<bool>>,
) {
    let any = "127.0.0.1:0".parse().unwrap();
    let listener = Listener::bind(any, ListenerOptions::new()).await.unwrap();
    let local = listener.local_addr().unwrap();
    *addr.lock().unwrap() = Some(local);
    let stopped = async move {
        while !*stop.lock().unwrap() {
            rt::sleep(Duration::from_millis(5)).await;
        }
    };
    Server::builder()
        .listener(listener)
        .slot(&slot)
        .route_by(placement, key)
        .add_service(Handed)
        .serve_with_shutdown(stopped)
        .await
        .unwrap();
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
            let stop = Arc::new(Mutex::new(false));
            let mut addrs = Vec::new();
            let mut runners = Vec::new();
            for slot in Slot::group(2) {
                let addr = Arc::new(Mutex::new(None));
                addrs.push(addr.clone());
                let make = {
                    let stop = stop.clone();
                    move || serve_slot(slot, placement, addr, stop)
                };
                runners.push(std::thread::spawn(move || rt::block_on(make())));
            }
            let mut ready = Vec::new();
            for addr in addrs {
                loop {
                    if let Some(addr) = *addr.lock().unwrap() {
                        ready.push(addr);
                        break;
                    }
                    rt::sleep(Duration::from_millis(1)).await;
                }
            }

            // Accepted on slot 0, run on slot 1.
            let c = client(ready[0]);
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
            assert_eq!(field(&conn, "local"), ready[0].to_string());

            c.inner().close();
            *stop.lock().unwrap() = true;
            for runner in runners {
                {
                    // Joined off this thread: its runtime must keep going.
                    while !runner.is_finished() {
                        rt::sleep(Duration::from_millis(1)).await;
                    }
                    runner.join().unwrap();
                }
            }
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

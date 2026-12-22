//! Servers of `Slots` joined by a [`ServerBridge`], routed without keys.

use bytes::Bytes;
use grpc_compio::routing::{Route, RouteKey, RouteRequest};
use grpc_compio::server::{Call, Server, ServerBridge, Service, Slot, SlotHandle, Slots};
use grpc_compio::service::InterceptedService;
use grpc_compio::{Code, Request, Status, rt};

use super::slot_lanes::{h2_on, steer};
use super::slots::{any, expect_config, stop};
use crate::common::{call, request};

/// Answers OK with its label, and the port the call was made on, as
/// [`with_port`] noted it.
struct Labeled(String);

fn labeled(label: impl Into<String>) -> impl Service {
    InterceptedService::new(Labeled(label.into()), with_port)
}

fn with_port(mut request: Request<()>) -> Result<Request<()>, Status> {
    let port = request.local_addr().map_or(0, |addr| addr.port());
    let port = port.to_string().parse().expect("a number");
    request.metadata_mut().insert("seen-port", port);
    Ok(request)
}

impl Service for Labeled {
    async fn call(&self, call: Call) -> Status {
        let port = call.headers().get("seen-port").expect("noted");
        Status::ok(format!("{} {}", self.0, port.to_str().unwrap()))
    }
}

/// Routes by the method's name, without a placement.
fn by_method(req: &RouteRequest<'_>) -> Route {
    match req.path().rsplit('/').next() {
        Some("Cross") => Route::Bridge,
        Some("Refuse") => Route::Reject(Status::permission_denied("no")),
        Some("Key") => Route::Key(RouteKey::from(1)),
        _ => Route::Here,
    }
}

/// Slot 0's answer to `/test.Any/<method>` on `addr`.
async fn ask(addr: std::net::SocketAddr, method: &str) -> Status {
    let (stream, _) = steer(addr, 0).await.expect("steered");
    let mut h2 = h2_on(stream).await;
    let path = format!("/test.Any/{method}");
    call(&mut h2, request(&path, &[]), Bytes::new())
        .await
        .status()
}

/// A control slot at one end of `link`, listening.
fn control(link: &ServerBridge) -> SlotHandle {
    let link = link.clone();
    Slot::new("control")
        .add_server(move |_slot| {
            Server::builder()
                .listen(any())
                .bridge(&link)
                .fallback(labeled("control"))
        })
        .serve()
}

#[test]
fn route_needs_no_placement() {
    rt::block_on(async {
        let link = ServerBridge::new();
        let control = control(&link);
        control.ready().await.unwrap();
        let data = Slots::new("data", 2)
            .add_server(move |slot| {
                Server::builder()
                    .listen(any())
                    .route(by_method)
                    .bridge(&link)
                    .fallback(labeled(format!("data-{}", slot.id())))
            })
            .serve();
        data.ready().await.unwrap();
        let addr = data.local_addrs()[0];
        let port = addr.port();
        // A key runs where the call arrived: nobody owns it.
        for method in ["Here", "Key"] {
            let answer = ask(addr, method).await;
            assert_eq!(answer.message(), format!("data-0 {port}"), "{method}");
        }
        assert_eq!(ask(addr, "Refuse").await.code(), Code::PermissionDenied);
        assert_eq!(
            ask(addr, "Cross").await.message(),
            format!("control {port}")
        );
        stop(data).await;
        stop(control).await;

        let mut alone = Server::builder().listen(any()).route(by_method);
        let served = alone.fallback(labeled("alone")).serve().await;
        expect_config(served, "route_by");
    });
}

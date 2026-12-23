//! Slot routing with a placement that names no other slot: what a placement's answers that keep a call here, or name no
//! real slot, do to it.

use crate::common;

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use common::placements::shard_router;
use common::script::script;
use common::{call, connect, framed, request};
use grpc_compio::routing::{Lookup, Placement, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::{Call, Server};
use grpc_compio::{Code, Status, rt};

/// Answers every key with one lookup; a miss resolves to `resolved`, or
/// never when that is `Err(())`.
#[derive(Clone)]
struct Fixed {
    lookup: Lookup,
    resolved: Result<Option<u32>, ()>,
}

impl Placement for Fixed {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        self.lookup.clone()
    }

    fn resolve(
        &self,
        _key: RouteKey,
        _req: &RouteRequest<'_>,
    ) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> {
        match self.resolved {
            Ok(slot) => Box::pin(async move { slot.map(SlotId::new) }),
            Err(()) => Box::pin(std::future::pending()),
        }
    }
}

/// A call for shard 7, with the extra headers, to two slots that route by `placement`: the call's status and the owner slot it names.
async fn routed(placement: Fixed, extra: &[(&str, &str)]) -> (Status, Option<String>) {
    let (handle, addr) = common::on_slots(2, move |_slot, mut server: Server| {
        let echo = script(|mut call: Call| async move {
            let _ = call.requests.message().await;
            if call.path().ends_with("/Sleep") {
                rt::sleep(Duration::from_secs(3600)).await;
            }
            Status::ok("")
        });
        server = server.route_by(placement.clone(), shard_router);
        server.add_service(echo)
    })
    .await;
    let mut h2 = connect(addr).await;
    let mut headers = vec![("shard-id", "7")];
    headers.extend_from_slice(extra);
    let method = if extra.is_empty() { "Echo" } else { "Sleep" };
    let path = format!("/e2e.Slot/{method}");
    let answer = call(&mut h2, request(&path, &headers), framed(b"x")).await;
    drop(h2);
    common::stop_slots(handle).await;
    let hint = answer
        .headers
        .get("compio-owner-slot")
        .map(|v| v.to_str().unwrap().to_owned());
    (answer.status(), hint)
}

/// A key no slot owns runs where it arrives, naming no owner.
#[test]
fn a_key_no_slot_owns_runs_here() {
    rt::test(|| async {
        let here = Fixed {
            lookup: Lookup::Here,
            resolved: Ok(None),
        };
        let (status, hint) = routed(here, &[]).await;
        assert_eq!(status.code(), Code::Ok, "{status:?}");
        assert_eq!(hint, None);
    });
}

/// A key the placement can't place once asked runs where it arrives.
#[test]
fn a_miss_resolved_to_no_slot_runs_here() {
    rt::test(|| async {
        let unplaced = Fixed {
            lookup: Lookup::Miss,
            resolved: Ok(None),
        };
        let (status, hint) = routed(unplaced, &[]).await;
        assert_eq!(status.code(), Code::Ok, "{status:?}");
        assert_eq!(hint, None);
    });
}

/// A miss that doesn't resolve before the call's deadline runs here, and
/// ends at the deadline.
#[test]
fn a_miss_unresolved_by_the_deadline_runs_here_until_it() {
    rt::test(|| async {
        let stuck = Fixed {
            lookup: Lookup::Miss,
            resolved: Err(()),
        };
        let (status, _) = routed(stuck, &[("grpc-timeout", "50m")]).await;
        assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    });
}

/// A placement naming a slot that isn't there fails the call INTERNAL.
#[test]
fn an_owner_that_is_no_slot_fails_the_call() {
    rt::test(|| async {
        let nowhere = Fixed {
            lookup: Lookup::Slot(SlotId::new(5)),
            resolved: Ok(None),
        };
        let (status, _) = routed(nowhere, &[]).await;
        assert_eq!(status.code(), Code::Internal);
        assert_eq!(
            status.message(),
            "the placement named slot 5, but there are 2 slots"
        );
    });
}

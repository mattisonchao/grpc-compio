//! The routing API on its own: route keys (pinned by test vectors), routers,
//! placements and slots.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, Router, SlotId};
use grpc_compio::rt;

/// `RouteKey::from_bytes` is XXH3-64 with seed 0, so clients in any
/// language compute the same keys. Don't change these values to make the
/// test pass: a change sends string keys to other slots than clients
/// compute.
#[test]
fn route_key_from_bytes_vectors() {
    assert_eq!(RouteKey::from_bytes(b"").get(), 0x2d06_8005_38d3_94c2);
    assert_eq!(
        RouteKey::from_bytes(b"tenant-a").get(),
        0x635c_5beb_e6e5_f781
    );
    assert_ne!(
        RouteKey::from_bytes(b"tenant-b"),
        RouteKey::from_bytes(b"tenant-a")
    );
}

#[test]
fn route_keys_from_numbers() {
    let key = RouteKey::from(7u64);
    assert_eq!(key.get(), 7);
    assert_eq!(u64::from(key), 7);
    assert_eq!(key.to_string(), "7");
}

/// A router is any `Fn(&str, &MetadataMap) -> Route` that is `Clone`.
#[test]
fn closures_are_routers() {
    fn route_of(router: impl Router, metadata: &MetadataMap) -> Route {
        router.clone().route("/test.Svc/Get", metadata)
    }
    let by_tenant = |path: &str, metadata: &MetadataMap| {
        assert_eq!(path, "/test.Svc/Get");
        match metadata.get("tenant") {
            Some(tenant) if tenant.to_str().ok() == Some("nobody") => {
                Route::Reject(grpc_compio::Status::permission_denied("no"))
            }
            Some(tenant) => Route::Key(RouteKey::from_bytes(tenant.as_encoded_bytes())),
            None => Route::Here,
        }
    };
    let mut metadata = MetadataMap::new();
    assert!(matches!(route_of(by_tenant, &metadata), Route::Here));
    metadata.insert("tenant", "tenant-a".parse().unwrap());
    let Route::Key(key) = route_of(by_tenant, &metadata) else {
        panic!("a tenant is a key");
    };
    assert_eq!(key, RouteKey::from_bytes(b"tenant-a"));
    metadata.insert("tenant", "nobody".parse().unwrap());
    let Route::Reject(status) = route_of(by_tenant, &metadata) else {
        panic!("rejected");
    };
    assert_eq!(status.code(), grpc_compio::Code::PermissionDenied);
}

/// A placement that never misses needs only `lookup`; the default
/// `resolve` answers `None`.
#[derive(Clone)]
struct Even;

impl Placement for Even {
    fn lookup(&self, key: RouteKey) -> Lookup {
        if key.get().is_multiple_of(2) {
            Lookup::Slot(SlotId::new(0))
        } else {
            Lookup::Here
        }
    }
}

/// A placement that misses and resolves on its own, counting resolves.
#[derive(Clone, Default)]
struct Counting {
    resolves: Rc<Cell<u32>>,
}

impl Placement for Counting {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        Lookup::Miss
    }

    fn resolve(&self, key: RouteKey) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> {
        let resolves = self.resolves.clone();
        Box::pin(async move {
            rt::sleep(std::time::Duration::from_millis(1)).await;
            resolves.set(resolves.get() + 1);
            Some(SlotId::new(key.get() as u32))
        })
    }
}

#[test]
fn placements_look_up_and_resolve() {
    rt::test(|| async {
        assert_eq!(Even.lookup(RouteKey::from(4)), Lookup::Slot(SlotId::new(0)));
        assert_eq!(Even.lookup(RouteKey::from(5)), Lookup::Here);
        assert_eq!(Even.resolve(RouteKey::from(5)).await, None);

        let counting = Counting::default();
        assert_eq!(counting.lookup(RouteKey::from(3)), Lookup::Miss);
        assert_eq!(
            counting.resolve(RouteKey::from(3)).await,
            Some(SlotId::new(3))
        );
        assert_eq!(counting.resolves.get(), 1);
    });
}

#[test]
fn slot_ids() {
    let id = SlotId::new(3);
    assert_eq!(id.get(), 3);
    assert_eq!(id.index(), 3);
    assert_eq!(u32::from(id), 3);
    assert_eq!(SlotId::from(3), id);
    assert_eq!(id.to_string(), "3");
}

#[cfg(feature = "server")]
#[test]
fn a_group_of_slots() {
    use grpc_compio::routing::Slot;

    let slots: Vec<Slot> = Slot::group(4).collect();
    assert_eq!(slots.len(), 4);
    for (index, slot) in slots.iter().enumerate() {
        assert_eq!(slot.id(), SlotId::new(index as u32));
        assert_eq!(slot.count(), 4);
    }
    // A slot goes to its own thread.
    let slot = slots[2].clone();
    let id = std::thread::spawn(move || slot.id()).join().unwrap();
    assert_eq!(id, SlotId::new(2));
}

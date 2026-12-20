//! Placements and routers for the core-routing scenarios: grpc-compio ships
//! none, so the scenarios bring their own (as applications do).

use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{CoreId, Lookup, Placement, Route, RouteKey};

/// The `shard-id` header is the key; a call without one has none, and a
/// `shard-id` that isn't a number is rejected.
pub fn shard_router(_path: &str, metadata: &MetadataMap) -> Route {
    let Some(value) = metadata.get("shard-id") else {
        return Route::Here;
    };
    match value.to_str().ok().and_then(|v| v.parse::<u64>().ok()) {
        Some(shard) => Route::Key(RouteKey::from(shard)),
        None => Route::Reject(grpc_compio::Status::invalid_argument("bad shard-id")),
    }
}

/// Spreads keys over `cores` cores by a hash of the key: every core
/// computes the same owner, and never misses.
#[derive(Debug, Clone, Copy)]
pub struct HashPlacement {
    cores: u32,
}

impl HashPlacement {
    pub fn new(cores: u32) -> Self {
        assert!(cores > 0);
        HashPlacement { cores }
    }

    /// The core that owns `key`.
    pub fn owner(&self, key: u64) -> CoreId {
        // The splitmix64 finalizer, then a multiply-shift into 0..cores.
        let mut z = key;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        CoreId::new(((u128::from(z) * u128::from(self.cores)) >> 64) as u32)
    }
}

impl Placement for HashPlacement {
    fn lookup(&self, key: RouteKey) -> Lookup {
        Lookup::Core(self.owner(key.get()))
    }
}

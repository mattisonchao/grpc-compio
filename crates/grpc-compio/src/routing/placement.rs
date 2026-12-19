//! Placement: which core owns a key.

use std::fmt;
use std::sync::Arc;

/// A core in a group of `N` cores, numbered `0..N`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CoreId(u32);

impl CoreId {
    /// The core numbered `index`.
    pub const fn new(index: u32) -> Self {
        CoreId(index)
    }

    /// This core's number.
    pub const fn get(self) -> u32 {
        self.0
    }

    /// This core's number, as an index into a per-core list.
    pub const fn index(self) -> usize {
        self.0 as usize
    }
}

impl From<u32> for CoreId {
    fn from(index: u32) -> Self {
        CoreId(index)
    }
}

impl From<CoreId> for u32 {
    fn from(id: CoreId) -> Self {
        id.0
    }
}

impl fmt::Display for CoreId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// Decides which core owns a route key.
///
/// Every core, and the application placing its state, must see the same
/// answer for a key at a given moment. `None` means no owner is known here,
/// and the call runs on the core that accepted it.
///
/// [`HashPlacement`] and [`BucketPlacement`](super::BucketPlacement) are the
/// built-in placements. An application with its own rule (for example, the
/// core with the fewest shards) implements this trait over its own table.
/// Clients can't compute such a placement, so they must learn the owner from
/// the application.
pub trait Placement: Send + Sync + 'static {
    /// The core that owns `key`, if one is known.
    fn core_of(&self, key: u64) -> Option<CoreId>;

    /// This placement in a form a client can compute itself, for the
    /// placement service that clients routing calls to the owner core read
    /// (see [`CoreAwareChannel`](crate::client::CoreAwareChannel)). `None`,
    /// the default, for a placement only the application can compute:
    /// clients then send every call to the shared port, and the server
    /// redirects it.
    fn spec(&self) -> Option<PlacementSpec> {
        None
    }

    /// A number that changes whenever the placement does, such as a bucket
    /// table's version; 0, the default, for one that never changes. A
    /// server stamps it on calls it had to redirect, so clients that route
    /// by an older version know to fetch the placement again.
    fn version(&self) -> u64 {
        0
    }
}

impl<P: Placement + ?Sized> Placement for Arc<P> {
    fn core_of(&self, key: u64) -> Option<CoreId> {
        (**self).core_of(key)
    }

    fn spec(&self) -> Option<PlacementSpec> {
        (**self).spec()
    }

    fn version(&self) -> u64 {
        (**self).version()
    }
}

impl<P: Placement + ?Sized> Placement for Box<P> {
    fn core_of(&self, key: u64) -> Option<CoreId> {
        (**self).core_of(key)
    }

    fn spec(&self) -> Option<PlacementSpec> {
        (**self).spec()
    }

    fn version(&self) -> u64 {
        (**self).version()
    }
}

/// The splitmix64 finalizer, which scrambles a key so that nearby keys (shard
/// 0, 1, 2, …) land far apart.
///
/// This is part of the placement specification and will not change. In terms
/// of wrapping 64-bit unsigned arithmetic:
///
/// ```text
/// z = key
/// z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
/// z = (z ^ (z >> 27)) * 0x94d049bb133111eb
/// z = z ^ (z >> 31)
/// ```
///
/// Unlike the full splitmix64 generator, no constant is added first, so
/// `mix64(0) == 0`.
pub const fn mix64(key: u64) -> u64 {
    let mut z = key;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Lamping and Veach's jump consistent hash: maps `key` to a bucket in
/// `0..buckets`.
///
/// When `buckets` grows from `n` to `n + 1`, only about `1 / (n + 1)` of the
/// keys move, and all of them move to the new bucket `n`.
///
/// This is part of the placement specification and will not change. It is
/// the algorithm from "A Fast, Minimal Memory, Consistent Hash Algorithm"
/// (2014), with 64-bit wrapping unsigned arithmetic for `key`, signed 64-bit
/// integers for `b` and `j`, and IEEE 754 double precision for the division:
///
/// ```text
/// b = -1, j = 0
/// while j < buckets:
///     b = j
///     key = key * 2862933555777941757 + 1
///     j = floor((b + 1) * (2^31 / ((key >> 33) + 1)))
/// return b
/// ```
///
/// # Panics
///
/// If `buckets` is zero.
pub fn jump_hash(mut key: u64, buckets: u32) -> u32 {
    assert!(buckets > 0, "jump_hash needs at least one bucket");
    let mut b: i64 = -1;
    let mut j: i64 = 0;
    while j < i64::from(buckets) {
        b = j;
        key = key.wrapping_mul(2_862_933_555_777_941_757).wrapping_add(1);
        j = ((b + 1) as f64 * ((1u64 << 31) as f64 / ((key >> 33) + 1) as f64)) as i64;
    }
    b as u32
}

/// The default placement: `core = jump_hash(mix64(key), N)`.
///
/// The owner depends only on the key and the number of cores, so every core
/// and every client computes the same answer with no shared table. The
/// function is fixed and specified by [`mix64`] and [`jump_hash`]; clients in
/// other languages can reimplement it and check their results against the
/// test vectors in this crate's `tests/data/placement_vectors.txt`. If `N`
/// changes (a restart with more cores), only about `1 / N` of the keys move.
///
/// A hash spreads keys evenly only when there are many keys per core. With
/// few keys (8 shards on 8 cores, say), some cores usually get two or three
/// and others none; use [`BucketPlacement`](super::BucketPlacement) or a
/// custom [`Placement`] then.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HashPlacement {
    cores: u32,
}

impl HashPlacement {
    /// A hash placement over `cores` cores.
    ///
    /// # Panics
    ///
    /// If `cores` is zero.
    pub fn new(cores: u32) -> Self {
        assert!(cores > 0, "a placement needs at least one core");
        HashPlacement { cores }
    }

    /// The number of cores.
    pub fn cores(&self) -> u32 {
        self.cores
    }

    /// The core that owns `key`. Never fails, unlike the trait method.
    pub fn core(&self, key: u64) -> CoreId {
        CoreId(jump_hash(mix64(key), self.cores))
    }
}

impl Placement for HashPlacement {
    fn core_of(&self, key: u64) -> Option<CoreId> {
        Some(self.core(key))
    }

    fn spec(&self) -> Option<PlacementSpec> {
        Some(PlacementSpec::Hash(*self))
    }
}

/// A placement a client can compute on its own: what a server's placement
/// service reports.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum PlacementSpec {
    /// [`HashPlacement`] over its number of cores.
    Hash(HashPlacement),
    /// [`BucketPlacement`](super::BucketPlacement), at one version of its
    /// table.
    Buckets(Arc<super::BucketTable>),
}

impl PlacementSpec {
    /// The core that owns `key`.
    pub fn core(&self, key: u64) -> CoreId {
        match self {
            PlacementSpec::Hash(hash) => hash.core(key),
            PlacementSpec::Buckets(table) => table.core(key),
        }
    }

    /// The number of cores.
    pub fn cores(&self) -> u32 {
        match self {
            PlacementSpec::Hash(hash) => hash.cores(),
            PlacementSpec::Buckets(table) => table.cores(),
        }
    }

    /// The placement's version: the bucket table's, or 0 for a hash.
    pub fn version(&self) -> u64 {
        match self {
            PlacementSpec::Hash(_) => 0,
            PlacementSpec::Buckets(table) => table.version(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mix64_known_values() {
        assert_eq!(mix64(0), 0);
        // splitmix64 seeded with 0 yields mix64(0x9e3779b97f4a7c15) first.
        assert_eq!(mix64(0x9e37_79b9_7f4a_7c15), 0xe220_a839_7b1d_cdaf);
    }

    #[test]
    fn jump_hash_single_bucket() {
        for key in [0, 1, 42, u64::MAX] {
            assert_eq!(jump_hash(key, 1), 0);
        }
    }

    #[test]
    fn jump_hash_in_range() {
        for key in 0..1000u64 {
            for n in [1, 2, 3, 7, 64, 1000, u32::MAX] {
                assert!(jump_hash(mix64(key), n) < n);
            }
        }
    }

    #[test]
    fn hash_placement_matches_functions() {
        let p = HashPlacement::new(16);
        for key in 0..100 {
            assert_eq!(p.core_of(key), Some(CoreId::new(jump_hash(mix64(key), 16))));
        }
    }

    #[test]
    #[should_panic]
    fn zero_cores_panics() {
        HashPlacement::new(0);
    }
}

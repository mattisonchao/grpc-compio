//! Bucket placement: keys hash into buckets, and a table maps buckets to cores.

use std::fmt;
use std::sync::{Arc, RwLock};

use super::placement::{CoreId, Placement, PlacementSpec, mix64};

/// One version of a bucket table: the core of each bucket.
///
/// Tables never change in place. [`BucketPlacement`] replaces the whole table,
/// with a higher version, so a reader holding one sees a consistent view.
#[derive(Clone, PartialEq, Eq)]
pub struct BucketTable {
    version: u64,
    cores: u32,
    owners: Box<[CoreId]>,
}

impl BucketTable {
    /// The starting table for `cores` cores and `buckets` buckets: bucket `b`
    /// belongs to core `b % cores`. Its version is 0.
    ///
    /// # Panics
    ///
    /// If `cores` is zero or `buckets` is less than `cores`.
    pub fn new(cores: u32, buckets: u32) -> Self {
        assert!(cores > 0, "a placement needs at least one core");
        assert!(
            buckets >= cores,
            "a bucket placement needs at least as many buckets ({buckets}) as cores ({cores})"
        );
        BucketTable {
            version: 0,
            cores,
            owners: (0..buckets).map(|b| CoreId::new(b % cores)).collect(),
        }
    }

    /// A table with the given owners, one per bucket, for example one a
    /// client fetched from a server.
    ///
    /// # Panics
    ///
    /// If `cores` is zero, there are fewer owners than cores, or an owner is
    /// not below `cores`.
    pub fn from_owners(cores: u32, version: u64, owners: Vec<CoreId>) -> Self {
        assert!(cores > 0, "a placement needs at least one core");
        assert!(
            owners.len() >= cores as usize && u32::try_from(owners.len()).is_ok(),
            "a bucket placement needs between {cores} and {} buckets, got {}",
            u32::MAX,
            owners.len()
        );
        for (bucket, owner) in owners.iter().enumerate() {
            assert!(
                owner.get() < cores,
                "bucket {bucket} is assigned to core {owner}, but there are only {cores} cores"
            );
        }
        BucketTable {
            version,
            cores,
            owners: owners.into_boxed_slice(),
        }
    }

    /// The version. Each change through [`BucketPlacement`] adds one.
    pub fn version(&self) -> u64 {
        self.version
    }

    /// The number of cores.
    pub fn cores(&self) -> u32 {
        self.cores
    }

    /// The number of buckets.
    pub fn buckets(&self) -> u32 {
        self.owners.len() as u32
    }

    /// The bucket of `key`: `mix64(key) % buckets`.
    pub fn bucket_of(&self, key: u64) -> u32 {
        (mix64(key) % u64::from(self.buckets())) as u32
    }

    /// The core that owns `bucket`.
    ///
    /// # Panics
    ///
    /// If `bucket` is out of range.
    pub fn owner(&self, bucket: u32) -> CoreId {
        self.owners[bucket as usize]
    }

    /// The core that owns `key`.
    pub fn core(&self, key: u64) -> CoreId {
        self.owner(self.bucket_of(key))
    }

    /// The owner of each bucket, in bucket order.
    pub fn owners(&self) -> &[CoreId] {
        &self.owners
    }
}

impl fmt::Debug for BucketTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BucketTable")
            .field("version", &self.version)
            .field("cores", &self.cores)
            .field("buckets", &self.owners.len())
            .finish()
    }
}

/// A placement through reassignable buckets: `bucket = mix64(key) % B`, then
/// `core = table[bucket]`.
///
/// `B`, the number of buckets, is fixed and at least the number of cores (a
/// few hundred or thousand works well). The table starts as `bucket % N`.
/// The application can move buckets to other cores at runtime, for example
/// to take load off a busy core: it first moves the state of the keys in
/// those buckets, then calls [`reassign`](Self::reassign). Calls that start
/// afterwards go to the new core.
///
/// Clones share one table, so the application and every core see each change.
/// A change replaces the whole table (an `Arc`) and adds one to its version;
/// [`table`](Self::table) returns a snapshot that won't change underneath
/// its reader. The key-to-bucket step uses [`mix64`], so clients that know
/// the table can compute the same placement.
#[derive(Clone)]
pub struct BucketPlacement {
    table: Arc<RwLock<Arc<BucketTable>>>,
}

impl BucketPlacement {
    /// A bucket placement over `cores` cores with `buckets` buckets, starting
    /// from [`BucketTable::new`].
    ///
    /// # Panics
    ///
    /// If `cores` is zero or `buckets` is less than `cores`.
    pub fn new(cores: u32, buckets: u32) -> Self {
        Self::from_table(BucketTable::new(cores, buckets))
    }

    /// A bucket placement that starts from `table`.
    pub fn from_table(table: BucketTable) -> Self {
        BucketPlacement {
            table: Arc::new(RwLock::new(Arc::new(table))),
        }
    }

    /// The current table.
    pub fn table(&self) -> Arc<BucketTable> {
        self.table.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// The current version.
    pub fn version(&self) -> u64 {
        self.table.read().unwrap_or_else(|e| e.into_inner()).version
    }

    /// The core that owns `key` now.
    pub fn core(&self, key: u64) -> CoreId {
        self.table
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .core(key)
    }

    /// Moves each `(bucket, core)` in `moves` to its core, all in one new
    /// version, and returns that version.
    ///
    /// # Panics
    ///
    /// If a bucket or core is out of range. The table is unchanged then.
    pub fn reassign(&self, moves: impl IntoIterator<Item = (u32, CoreId)>) -> u64 {
        let mut current = self.table.write().unwrap_or_else(|e| e.into_inner());
        let mut next = BucketTable::clone(&current);
        for (bucket, core) in moves {
            assert!(
                bucket < next.buckets(),
                "bucket {bucket} is out of range (there are {} buckets)",
                next.buckets()
            );
            assert!(
                core.get() < next.cores,
                "core {core} is out of range (there are {} cores)",
                next.cores
            );
            next.owners[bucket as usize] = core;
        }
        next.version += 1;
        let version = next.version;
        *current = Arc::new(next);
        version
    }

    /// Replaces the table, for example with a newer one fetched from a
    /// server. Ignores `table` and returns false if its version is not newer
    /// than the current one.
    pub fn replace(&self, table: BucketTable) -> bool {
        let mut current = self.table.write().unwrap_or_else(|e| e.into_inner());
        if table.version <= current.version {
            return false;
        }
        *current = Arc::new(table);
        true
    }
}

impl Placement for BucketPlacement {
    fn core_of(&self, key: u64) -> Option<CoreId> {
        Some(self.core(key))
    }

    fn spec(&self) -> Option<PlacementSpec> {
        Some(PlacementSpec::Buckets(self.table()))
    }

    fn version(&self) -> u64 {
        BucketPlacement::version(self)
    }
}

impl fmt::Debug for BucketPlacement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("BucketPlacement")
            .field(&*self.table())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn starts_round_robin() {
        let p = BucketPlacement::new(4, 16);
        let table = p.table();
        assert_eq!(table.version(), 0);
        assert_eq!(table.buckets(), 16);
        for b in 0..16 {
            assert_eq!(table.owner(b), CoreId::new(b % 4));
        }
        for key in 0..1000 {
            let bucket = (mix64(key) % 16) as u32;
            assert_eq!(p.core_of(key), Some(CoreId::new(bucket % 4)));
        }
    }

    #[test]
    fn reassign_moves_only_that_bucket() {
        let p = BucketPlacement::new(4, 64);
        let before = p.table();
        let shared = p.clone();
        assert_eq!(shared.reassign([(5, CoreId::new(3))]), 1);
        let after = p.table();
        assert_eq!(after.version(), 1);
        for key in 0..10_000 {
            let bucket = before.bucket_of(key);
            if bucket == 5 {
                assert_eq!(p.core(key), CoreId::new(3));
            } else {
                assert_eq!(p.core(key), before.core(key));
            }
        }
        // The old snapshot is unchanged.
        assert_eq!(before.owner(5), CoreId::new(1));
        assert_eq!(before.version(), 0);
    }

    #[test]
    fn reassign_out_of_range_leaves_table() {
        let p = BucketPlacement::new(2, 4);
        let r = std::panic::catch_unwind(|| p.reassign([(0, CoreId::new(1)), (9, CoreId::new(0))]));
        assert!(r.is_err());
        assert_eq!(p.version(), 0);
        assert_eq!(p.table().owner(0), CoreId::new(0));
        let r = std::panic::catch_unwind(|| p.reassign([(0, CoreId::new(2))]));
        assert!(r.is_err());
        assert_eq!(p.version(), 0);
    }

    #[test]
    fn replace_needs_newer_version() {
        let p = BucketPlacement::new(2, 4);
        let stale = BucketTable::from_owners(2, 0, vec![CoreId::new(1); 4]);
        assert!(!p.replace(stale));
        let newer = BucketTable::from_owners(2, 7, vec![CoreId::new(1); 4]);
        assert!(p.replace(newer));
        assert_eq!(p.version(), 7);
        assert_eq!(p.core(123), CoreId::new(1));
    }

    #[test]
    #[should_panic]
    fn fewer_buckets_than_cores_panics() {
        BucketPlacement::new(8, 4);
    }

    #[test]
    #[should_panic]
    fn owner_out_of_range_panics() {
        BucketTable::from_owners(2, 0, vec![CoreId::new(0), CoreId::new(2)]);
    }

    #[test]
    fn shared_across_threads() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<BucketPlacement>();
        assert_send_sync::<BucketTable>();

        let p = BucketPlacement::new(4, 256);
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let p = p.clone();
                std::thread::spawn(move || {
                    for key in 0..20_000 {
                        // Each read sees a whole table: the owner is valid
                        // and matches that snapshot.
                        let table = p.table();
                        assert!(table.core(key).get() < 4);
                    }
                })
            })
            .collect();
        for round in 0..100u32 {
            p.reassign([(round % 256, CoreId::new(round % 4))]);
        }
        for r in readers {
            r.join().unwrap();
        }
        assert_eq!(p.version(), 100);
    }
}

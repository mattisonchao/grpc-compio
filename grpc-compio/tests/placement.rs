//! Placement: golden vectors that pin the hash, and how keys spread and move.
//!
//! `tests/data/placement_vectors.txt` lists, for a fixed set of keys,
//! `mix64(key)` and `HashPlacement::new(n).core(key)` for n = 1..=64. If this
//! test fails, the placement function changed, which would send keys to
//! different cores than clients and earlier releases compute. Don't
//! regenerate the file to make it pass. It was generated once with
//! `GRPC_COMPIO_WRITE_VECTORS=1 cargo test --test placement`.

use grpc_compio::routing::{BucketPlacement, CoreId, HashPlacement, Placement, jump_hash, mix64};

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/data/placement_vectors.txt"
);
const MAX_CORES: u32 = 64;

/// The keys in the vectors file: edge values, small sequential ids, powers of
/// two, and a few arbitrary ones.
fn vector_keys() -> Vec<u64> {
    let mut keys: Vec<u64> = (0..=16).collect();
    keys.extend([
        31,
        42,
        63,
        64,
        100,
        255,
        256,
        1000,
        1023,
        1024,
        65_535,
        65_536,
        1_000_000,
        (1 << 32) - 1,
        1 << 32,
        1 << 40,
        1 << 53,
        (1 << 63) - 1,
        1 << 63,
        0xdead_beef,
        0x0123_4567_89ab_cdef,
        0xfedc_ba98_7654_3210,
        0x9e37_79b9_7f4a_7c15,
        u64::MAX - 1,
        u64::MAX,
    ]);
    keys
}

fn render() -> String {
    let mut out = String::from(
        "# grpc-compio placement test vectors.\n\
         #\n\
         # HashPlacement: core = jump_hash(mix64(key), n), see grpc_compio::routing.\n\
         # Each line: <key> <mix64(key) in hex> <core for n = 1> <n = 2> ... <n = 64>.\n\
         # Keys and mix64 are unsigned 64-bit; cores are 0-based.\n",
    );
    for key in vector_keys() {
        out.push_str(&format!("{key} {:016x}", mix64(key)));
        for n in 1..=MAX_CORES {
            out.push_str(&format!(" {}", HashPlacement::new(n).core(key)));
        }
        out.push('\n');
    }
    out
}

#[test]
fn golden_vectors() {
    let expected = render();
    if std::env::var_os("GRPC_COMPIO_WRITE_VECTORS").is_some() {
        std::fs::write(VECTORS, &expected).unwrap();
        return;
    }
    let file = std::fs::read_to_string(VECTORS).expect("placement vectors file");
    // Check line by line, so a failure names the key that moved.
    let mut lines = 0;
    for line in file.lines().filter(|l| !l.starts_with('#')) {
        let mut fields = line.split_whitespace();
        let key: u64 = fields.next().unwrap().parse().unwrap();
        let mixed = u64::from_str_radix(fields.next().unwrap(), 16).unwrap();
        assert_eq!(mix64(key), mixed, "mix64({key}) changed");
        for (n, core) in (1..=MAX_CORES).zip(fields.by_ref()) {
            let core: u32 = core.parse().unwrap();
            assert_eq!(
                HashPlacement::new(n).core_of(key),
                Some(CoreId::new(core)),
                "placement of key {key} on {n} cores changed"
            );
        }
        assert!(fields.next().is_none(), "extra fields for key {key}");
        lines += 1;
    }
    assert_eq!(lines, vector_keys().len());
    assert_eq!(file, expected);
}

/// Counts keys per core for `keys` keys.
fn spread(placement: &impl Placement, cores: u32, keys: u64) -> Vec<u64> {
    let mut counts = vec![0u64; cores as usize];
    for key in 0..keys {
        counts[placement.core_of(key).unwrap().index()] += 1;
    }
    counts
}

fn assert_even(counts: &[u64], keys: u64, tolerance: f64, what: &str) {
    let mean = keys as f64 / counts.len() as f64;
    for (core, &count) in counts.iter().enumerate() {
        let off = (count as f64 - mean).abs() / mean;
        assert!(
            off <= tolerance,
            "{what}: core {core} of {} has {count} keys, mean {mean:.0} ({:.1}% off)",
            counts.len(),
            off * 100.0
        );
    }
}

#[test]
fn hash_spreads_sequential_keys_evenly() {
    const KEYS: u64 = 200_000;
    for cores in [2, 3, 4, 7, 8, 12, 16, 33, 64] {
        let counts = spread(&HashPlacement::new(cores), cores, KEYS);
        assert_even(&counts, KEYS, 0.10, &format!("hash, {cores} cores"));
    }
}

#[test]
fn hash_spreads_strided_keys_evenly() {
    // Keys that share low bits, like ids allocated in steps.
    const KEYS: u64 = 100_000;
    let cores = 16;
    let p = HashPlacement::new(cores);
    let mut counts = vec![0u64; cores as usize];
    for i in 0..KEYS {
        counts[p.core(i << 20).index()] += 1;
    }
    assert_even(&counts, KEYS, 0.10, "hash, strided keys");
}

#[test]
fn growing_by_one_core_moves_about_one_nth() {
    const KEYS: u64 = 100_000;
    for n in 1..MAX_CORES {
        let before = HashPlacement::new(n);
        let after = HashPlacement::new(n + 1);
        let mut moved = 0u64;
        for key in 0..KEYS {
            let (a, b) = (before.core(key), after.core(key));
            if a != b {
                // Keys only ever move to the new core.
                assert_eq!(b, CoreId::new(n), "key {key} moved from {a} to {b}");
                moved += 1;
            }
        }
        let expected = KEYS as f64 / f64::from(n + 1);
        let off = (moved as f64 - expected).abs() / expected;
        assert!(
            off <= 0.15,
            "{n} -> {} cores moved {moved} of {KEYS} keys, expected about {expected:.0}",
            n + 1
        );
    }
}

#[test]
fn jump_hash_is_consistent_for_raw_keys() {
    // The same property for jump_hash alone, over unmixed keys.
    for key in (0..5_000u64).map(|k| k.wrapping_mul(0x9e37_79b9_7f4a_7c15)) {
        let mut last = 0;
        for n in 1..=MAX_CORES {
            let b = jump_hash(key, n);
            assert!(
                b == last || b == n - 1,
                "key {key}: {last} -> {b} at n = {n}"
            );
            last = b;
        }
    }
}

#[test]
fn buckets_spread_evenly_and_match_the_table() {
    const KEYS: u64 = 200_000;
    let p = BucketPlacement::new(8, 1024);
    let counts = spread(&p, 8, KEYS);
    assert_even(&counts, KEYS, 0.10, "buckets, 8 cores");
    let table = p.table();
    for key in 0..1000 {
        let bucket = (mix64(key) % 1024) as u32;
        assert_eq!(table.bucket_of(key), bucket);
        assert_eq!(p.core(key), CoreId::new(bucket % 8));
    }
}

#[test]
fn buckets_balance_few_keys() {
    // 8 shards on 8 cores: a hash leaves some cores empty, but buckets can be
    // assigned one per core.
    let hash = HashPlacement::new(8);
    let empty = (0..8)
        .filter(|&c| (0..8).all(|k| hash.core(k) != CoreId::new(c)))
        .count();
    assert!(empty > 0, "expected the hash to leave a core empty");

    let p = BucketPlacement::new(8, 1024);
    let table = p.table();
    p.reassign((0..8u64).map(|k| (table.bucket_of(k), CoreId::new(k as u32))));
    for k in 0..8u64 {
        assert_eq!(p.core(k), CoreId::new(k as u32));
    }
}

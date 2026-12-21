use super::xxh64;

#[test]
fn known_values() {
    // Reference values of the xxHash test suite.
    assert_eq!(xxh64(b"", 0), 0xEF46_DB37_51D8_E999);
    assert_eq!(xxh64(b"a", 0), 0xD24E_C4F1_A98C_6E5B);
    assert_eq!(xxh64(b"abc", 0), 0x44BC_2CF5_AD77_0999);
    assert_eq!(
        xxh64(b"Nobody inspects the spammish repetition", 0),
        0xFBCE_A83C_8A37_8BF1
    );
}

#[test]
fn every_length_path_is_deterministic() {
    // Lengths across the 32-byte stripes and the 8/4/1-byte tails.
    let data: Vec<u8> = (0..100u8).collect();
    let hashes: Vec<u64> = (0..data.len()).map(|n| xxh64(&data[..n], 7)).collect();
    let mut sorted = hashes.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), hashes.len(), "no collisions among prefixes");
    assert_ne!(xxh64(b"abc", 0), xxh64(b"abc", 1));
}

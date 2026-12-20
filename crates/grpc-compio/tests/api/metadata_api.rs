//! The smaller corners of the metadata API: conversions, comparisons,
//! iterator hints, entries and error texts.

use std::borrow::Borrow;
use std::cmp::Ordering;

use grpc_compio::metadata::{
    AsciiMetadataKey, AsciiMetadataValue, BinaryMetadataKey, BinaryMetadataValue, Entry,
    MetadataMap, MetadataValue,
};

/// The map hands out its header map for changes in place.
#[test]
fn as_mut_exposes_the_header_map() {
    let mut m = MetadataMap::new();
    let headers: &mut http::HeaderMap = m.as_mut();
    headers.insert("x-raw", "v".parse().unwrap());
    assert_eq!(m.get("x-raw").unwrap(), "v");
}

/// A binary value can be found and replaced in place.
#[test]
fn get_bin_mut_changes_the_value() {
    let mut m = MetadataMap::new();
    m.insert_bin("x-sig-bin", BinaryMetadataValue::from_bytes(b"\x01"));
    *m.get_bin_mut("x-sig-bin").unwrap() = BinaryMetadataValue::from_bytes(b"\x02");
    assert_eq!(
        m.get_bin("x-sig-bin").unwrap().to_bytes().unwrap().as_ref(),
        b"\x02"
    );
    assert!(m.get_bin_mut("x-sig").is_none());
}

/// Appended binary values follow the existing ones and removing takes the first.
#[test]
fn append_bin_and_remove_bin() {
    let mut m = MetadataMap::new();
    assert!(!m.append_bin("x-sig-bin", BinaryMetadataValue::from_bytes(b"a")));
    assert!(m.append_bin("x-sig-bin", BinaryMetadataValue::from_bytes(b"b")));
    assert_eq!(m.get_all_bin("x-sig-bin").iter().count(), 2);
    let first = m.remove_bin("x-sig-bin").unwrap();
    assert_eq!(first.to_bytes().unwrap().as_ref(), b"a");
    assert!(m.is_empty());
}

/// The iterators report the number of values they have left.
#[test]
fn iterators_report_size_hints() {
    let mut m = MetadataMap::new();
    m.insert("x-a", AsciiMetadataValue::from_static("1"));
    m.insert_bin("x-b-bin", BinaryMetadataValue::from_bytes(b"2"));
    assert_eq!(m.iter().size_hint().0, 2);
    assert_eq!(m.iter_mut().size_hint().0, 2);
    assert_eq!(m.values_mut().size_hint().0, 2);
}

/// Values of an occupied entry can be visited mutably from both ends.
#[test]
fn occupied_entry_values_iterate_mutably_from_the_back() {
    let mut m = MetadataMap::new();
    m.append("x-hop", AsciiMetadataValue::from_static("a"));
    m.append("x-hop", AsciiMetadataValue::from_static("b"));
    let Entry::Occupied(entry) = m.entry("x-hop").unwrap() else {
        panic!("x-hop is present");
    };
    let mut values = entry.into_iter();
    *values.next_back().unwrap() = AsciiMetadataValue::from_static("z");
    let all: Vec<_> = m
        .get_all("x-hop")
        .iter()
        .map(|v| v.to_str().unwrap().to_owned())
        .collect();
    assert_eq!(all, ["a", "z"]);
}

/// `or_insert_with` stores the default in a vacant entry, and `key`
/// names a vacant entry too.
#[test]
fn vacant_entry_takes_the_default() {
    let mut m = MetadataMap::new();
    let entry = m.entry("x-new").unwrap();
    assert_eq!(entry.key(), "x-new");
    let value = entry.or_insert_with(|| AsciiMetadataValue::from_static("d"));
    assert_eq!(*value, "d");
    assert_eq!(m.get("x-new").unwrap(), "d");
    // The same name is now occupied.
    assert_eq!(m.entry("x-new").unwrap().key(), "x-new");
}

/// `insert_mult` replaces every value and drains the old ones.
#[test]
fn insert_mult_drains_the_old_values() {
    let mut m = MetadataMap::new();
    m.append("x-hop", AsciiMetadataValue::from_static("a"));
    m.append("x-hop", AsciiMetadataValue::from_static("b"));
    let Entry::Occupied(mut entry) = m.entry("x-hop").unwrap() else {
        panic!("x-hop is present");
    };
    let old: Vec<_> = entry
        .insert_mult(AsciiMetadataValue::from_static("c"))
        .map(|v| v.to_str().unwrap().to_owned())
        .collect();
    assert_eq!(old, ["a", "b"]);
    assert_eq!(m.get_all("x-hop").iter().count(), 1);
}

/// A borrowed key stores and a `&String` looks up regardless of kind.
#[test]
fn borrowed_keys_store_and_look_up() {
    let key = AsciiMetadataKey::from_static("x-id");
    let mut m = MetadataMap::new();
    m.insert(&key, AsciiMetadataValue::from_static("1"));
    let name = String::from("x-id");
    assert!(m.contains_key(&name));
    assert!(!m.contains_key(&String::from("x-other")));
}

/// A key reads as text, bytes and a borrowed `str`, and compares with `str` both ways.
#[test]
fn key_conversions_and_comparisons() {
    let key = BinaryMetadataKey::from_static("x-sig-bin");
    let text: &str = key.as_ref();
    let bytes: &[u8] = key.as_ref();
    let borrowed: &str = key.borrow();
    assert_eq!(text, "x-sig-bin");
    assert_eq!(bytes, b"x-sig-bin");
    assert_eq!(borrowed, "x-sig-bin");
    assert!(*"x-sig-bin" == key);
    assert!(*"x-other-bin" != key);
}

/// Values convert from a `&String` and from a reference, and expose their wire bytes.
#[test]
fn value_conversions() {
    let text = String::from("hello");
    let value = MetadataValue::try_from(&text).unwrap();
    assert_eq!(value, "hello");
    assert!(MetadataValue::try_from(&String::from("bad\nvalue")).is_err());
    let copy = MetadataValue::from(&value);
    assert_eq!(copy, value);
    let bin = BinaryMetadataValue::from_bytes(&[0xff]);
    let wire: &[u8] = bin.as_ref();
    assert_eq!(wire, b"/w");
}

/// Values compare with a `String`, and references to values compare with values.
#[test]
fn value_comparisons() {
    let b = AsciiMetadataValue::from_static("b");
    assert_eq!(b.partial_cmp(&String::from("a")), Some(Ordering::Greater));
    assert_eq!(b.partial_cmp(&String::from("c")), Some(Ordering::Less));
    let a = AsciiMetadataValue::from_static("a");
    let a_ref = &a;
    assert!(a_ref == AsciiMetadataValue::from_static("a"));
    assert_eq!(PartialOrd::partial_cmp(&a_ref, &b), Some(Ordering::Less));
}

/// A text value's bytes are its wire form unchanged.
#[test]
fn ascii_to_bytes_is_the_wire_form() {
    let value = AsciiMetadataValue::from_static("plain");
    assert_eq!(value.to_bytes().unwrap().as_ref(), b"plain");
}

/// A value holding bytes beyond visible ASCII is not text, and the error says why.
#[test]
fn to_str_rejects_opaque_bytes() {
    let mut h = http::HeaderMap::new();
    h.insert(
        "x-raw",
        http::HeaderValue::from_bytes(b"caf\xc3\xa9").unwrap(),
    );
    let m = MetadataMap::from_headers(h);
    let err = m.get("x-raw").unwrap().to_str().unwrap_err();
    assert_eq!(
        err.to_string(),
        "metadata value holds bytes that are not visible ASCII"
    );
}

/// A binary value that is not base64 prints as its raw wire form, and
/// decoding it reports an invalid value.
#[test]
fn undecodable_binary_value_debugs_as_wire_text() {
    let mut h = http::HeaderMap::new();
    h.insert("x-sig-bin", "not*base64".parse().unwrap());
    let m = MetadataMap::from_headers(h);
    let value = m.get_bin("x-sig-bin").unwrap();
    assert_eq!(format!("{value:?}"), "\"not*base64\"");
    let err = value.to_bytes().unwrap_err();
    assert_eq!(err.to_string(), "invalid gRPC metadata value");
}

/// Parsing text that is not allowed in a header names the problem.
#[test]
fn invalid_value_text_is_reported() {
    let err = "bad\nvalue".parse::<MetadataValue<_>>().unwrap_err();
    let _: &grpc_compio::metadata::errors::InvalidMetadataValue = &err;
    assert_eq!(err.to_string(), "invalid gRPC metadata value");
}

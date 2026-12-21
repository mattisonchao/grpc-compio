use super::*;

#[test]
fn text_keys_reject_bad_names_and_the_bin_suffix() {
    for bad in [&b""[..], b"\x80", b"a:b", b"tab\tname", b"blob-bin"] {
        assert!(AsciiMetadataKey::from_bytes(bad).is_err(), "{bad:?}");
    }
    let key = AsciiMetadataKey::from_bytes(b"blob").unwrap();
    assert_eq!(key.as_str(), "blob");
}

#[test]
fn binary_keys_need_the_bin_suffix() {
    for bad in [&b""[..], b"\x80-bin", b"blob", b"blob-binary"] {
        assert!(BinaryMetadataKey::from_bytes(bad).is_err(), "{bad:?}");
    }
    let key = BinaryMetadataKey::from_bytes(b"Blob-Bin").unwrap();
    assert_eq!(key.as_str(), "blob-bin");
}

#[test]
fn parsing_and_display_agree() {
    let key: AsciiMetadataKey = "x-zone".parse().unwrap();
    assert_eq!(key.to_string(), "x-zone");
    assert_eq!(format!("{key:?}"), "\"x-zone\"");
    assert_eq!(Bytes::from(key.clone()), Bytes::from_static(b"x-zone"));
    assert_eq!(AsciiMetadataKey::from(&key), key);
    assert!("x-zone" == key);
    let by_ref = &key;
    assert!(by_ref == key);
    assert!(key == by_ref);
}

#[test]
#[should_panic]
fn static_binary_key_needs_suffix() {
    BinaryMetadataKey::from_static("plain");
}

#[test]
fn errors_are_printable() {
    let err = "bad key".parse::<AsciiMetadataKey>().unwrap_err();
    assert!(!err.to_string().is_empty());
}

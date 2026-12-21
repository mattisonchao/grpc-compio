use super::*;

#[test]
fn names_are_split_by_the_bin_suffix() {
    for name in ["user-agent", "x-trace", "bin", "x-binary"] {
        assert!(Ascii::is_valid_key(name), "{name}");
        assert!(!Binary::is_valid_key(name), "{name}");
    }
    for name in ["x-trace-bin", "-bin", "a-b-bin"] {
        assert!(!Ascii::is_valid_key(name), "{name}");
        assert!(Binary::is_valid_key(name), "{name}");
    }
}

#[test]
fn binary_round_trips_through_unpadded_base64() {
    let wire = Binary::wire_from_slice(&[0, 1, 2, 0xfe, 0xff]).unwrap();
    assert_eq!(wire.as_bytes(), b"AAEC/v8");
    assert_eq!(
        &Binary::unwire(wire.as_bytes()).unwrap()[..],
        &[0, 1, 2, 0xfe, 0xff]
    );
}

#[test]
fn binary_decoding_accepts_padding() {
    assert_eq!(&Binary::unwire(b"eHk=").unwrap()[..], b"xy");
    assert_eq!(&Binary::unwire(b"eHk").unwrap()[..], b"xy");
    assert!(Binary::unwire(b"e!k").is_err());
}

#[test]
fn ascii_rejects_control_bytes() {
    assert!(Ascii::wire_from_slice(b"line\nbreak").is_err());
    assert!(Ascii::wire_from_slice(b"fine text").is_ok());
}

#[test]
#[should_panic(expected = "not base64")]
fn binary_static_value_must_decode() {
    Binary::wire_from_static("**");
}

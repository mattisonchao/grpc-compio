use super::*;
use std::collections::hash_map::DefaultHasher;

type Text = AsciiMetadataValue;
type Raw = BinaryMetadataValue;

fn digest<T: Hash>(value: &T) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

#[allow(unsafe_code)]
fn raw_wire(wire: &'static [u8]) -> Raw {
    // SAFETY: every test input is printable ASCII, so a legal header value.
    unsafe { Raw::from_shared_unchecked(Bytes::from_static(wire)) }
}

#[test]
fn text_debug_escapes_like_a_header() {
    let quoted = Text::try_from(br#"say "hi""#).unwrap();
    assert_eq!(format!("{quoted:?}"), r#""say \"hi\"""#);
    let high = Text::try_from(b"\xc3\xa9t\xc3\xa9").unwrap();
    assert_eq!(format!("{high:?}"), r#""\xc3\xa9t\xc3\xa9""#);
}

#[test]
fn sensitive_values_are_hidden() {
    let mut text = Text::from_static("hunter2");
    text.set_sensitive(true);
    assert_eq!(format!("{text:?}"), "Sensitive");

    let mut raw = Raw::from_bytes(b"\x01\x02");
    assert!(!raw.is_sensitive());
    raw.set_sensitive(true);
    assert_eq!(format!("{raw:?}"), "Sensitive");
}

#[test]
fn emptiness_follows_the_encoding() {
    assert!(Text::unchecked_from_header_value(HeaderValue::from_static("")).is_empty());
    assert!(!Text::unchecked_from_header_value(HeaderValue::from_static("==")).is_empty());
    assert!(raw_wire(b"").is_empty());
    assert!(raw_wire(b"==").is_empty());
    assert!(raw_wire(b"====").is_empty());
    assert!(!raw_wire(b"Zg").is_empty());
    assert!(!raw_wire(b"?").is_empty());
}

#[test]
fn binary_conversions_encode() {
    let from_shared = Raw::try_from(Bytes::from_static(b"\xffkey")).unwrap();
    assert_eq!(from_shared.as_encoded_bytes(), b"/2tleQ");
    let from_vec = Raw::try_from(vec![0xff, b'k', b'e', b'y']).unwrap();
    assert_eq!(from_vec, from_shared);
    assert_eq!(Bytes::from(from_vec), Bytes::from_static(b"/2tleQ"));
}

#[test]
fn text_conversions_validate() {
    assert!(Text::try_from("tab\tok").is_ok());
    assert!(Text::try_from("nul\0").is_err());
    assert!(Text::try_from(String::from("cr\r")).is_err());
    assert!(Text::try_from(&b"lf\n"[..]).is_err());
    assert_eq!("v1".parse::<Text>().unwrap(), "v1");
}

#[test]
fn integers_become_decimal_text() {
    assert_eq!(Text::from(7u16), "7");
    assert_eq!(Text::from(-12i32), "-12");
    assert_eq!(Text::from(u64::MAX), u64::MAX.to_string());
    assert_eq!(Text::from(i64::MIN), i64::MIN.to_string());
    assert_eq!(Text::from(usize::MAX), usize::MAX.to_string());
    assert_eq!(Text::from(isize::MIN), isize::MIN.to_string());
}

#[test]
fn keys_become_text_values() {
    let key = MetadataKey::<Binary>::from_static("trace-bin");
    let value: Text = key.into();
    assert_eq!(value, "trace-bin");
}

#[test]
fn text_equality_is_exact() {
    let value = Text::from_static("Accept");
    assert_eq!(value, Text::from_static("Accept"));
    assert_ne!(value, Text::from_static("accept"));
    assert_eq!(value, "Accept");
    assert_eq!("Accept", value);
    assert_eq!(value, *b"Accept".as_slice());
    assert_eq!(String::from("Accept"), value);
    assert_ne!(value, "accept");
}

#[test]
fn binary_equality_uses_decoded_bytes() {
    let padded = Raw::from_static("aGVsbG8=");
    let bare = Raw::from_static("aGVsbG8");
    assert_eq!(padded, bare);
    assert_eq!(digest(&padded), digest(&bare));
    assert_eq!(padded, "hello");
    assert_eq!(*b"hello".as_slice(), bare);
    assert_ne!(padded, "aGVsbG8=");
    assert_ne!(padded, Raw::from_bytes(b"Hello"));
}

#[test]
fn undecodable_binary_values_form_one_class() {
    let a = raw_wire(b"#%");
    let b = raw_wire(b"%%%#");
    assert_eq!(a, b);
    assert_eq!(digest(&a), digest(&b));

    let good = Raw::from_bytes(b"#%");
    assert_ne!(a, good);
    assert_ne!(digest(&a), digest(&good));
    assert_ne!(a, "#%");
}

#[test]
fn hashes_separate_different_values() {
    assert_ne!(
        digest(&Text::from_static("one")),
        digest(&Text::from_static("two"))
    );
    assert_ne!(
        digest(&Raw::from_bytes(b"1")),
        digest(&Raw::from_bytes(b"2"))
    );
}

#[test]
fn ordering_uses_wire_bytes() {
    assert!(Text::from_static("a") < Text::from_static("b"));
    assert!(Text::from_static("b") > "a");
    assert!("a" < Text::from_static("b"));
    assert!(Raw::from_static("QQ") < Raw::from_static("Qg"));
}

#[test]
fn binary_debug_shows_decoded_bytes() {
    assert_eq!(format!("{:?}", Raw::from_bytes(b"ok\x00")), r#"b"ok\0""#);
}

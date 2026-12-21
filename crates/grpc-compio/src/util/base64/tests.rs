use super::*;
use base64::Engine as _;

#[test]
fn padding_only_differs_on_output() {
    let raw = b"\x00\xffgrpc";
    assert_eq!(STANDARD.encode(raw), "AP9ncnBj");
    assert_eq!(STANDARD.encode(b"ab"), "YWI=");
    assert_eq!(STANDARD_NO_PAD.encode(b"ab"), "YWI");
    for engine in [&STANDARD, &STANDARD_NO_PAD] {
        assert_eq!(engine.decode("YWI=").unwrap(), b"ab");
        assert_eq!(engine.decode("YWI").unwrap(), b"ab");
        assert!(engine.decode("Y$I").is_err());
    }
}

/// The engines are made at compile time; made at run time, they agree.
#[test]
fn engines_made_at_run_time_agree() {
    assert_eq!(engine(true).encode(b"ab"), STANDARD.encode(b"ab"));
    assert_eq!(engine(false).encode(b"ab"), STANDARD_NO_PAD.encode(b"ab"));
}

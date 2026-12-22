use super::*;

fn parse(args: &[&str]) -> Flags {
    Flags::parse(args.iter().map(|a| (*a).to_owned()))
}

#[test]
fn parses_commands_values_and_bare_flags() {
    let flags = parse(&[
        "smoke",
        "--target",
        "http://x",
        "--count=3",
        "--tls",
        "--http3",
    ]);
    assert_eq!(flags.command(), Some("smoke"));
    assert_eq!(flags.get("target"), Some("http://x"));
    assert_eq!(flags.parse_or("count", 0u32).expect("a number"), 3);
    assert!(flags.has("tls"));
    assert!(flags.has("http3"));
    assert!(!flags.has("route"));
    assert_eq!(flags.parse_or("slots", 1usize).expect("the default"), 1);
}

#[test]
fn reports_missing_and_invalid_flags() {
    let flags = parse(&["--count=x", "--off=false"]);
    assert_eq!(flags.command(), None);
    assert!(!flags.has("off"));
    assert!(matches!(flags.need("target"), Err(FlagError::Missing(_))));
    let error = flags.parse_or("count", 0u32).expect_err("not a number");
    assert!(error.to_string().starts_with("--count: \"x\""), "{error}");
}

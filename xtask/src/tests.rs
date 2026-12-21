use super::*;

const LINE: &str = r#"{"test":"a::b","failed":false,"seeds":2,"runs":4,"virtual_ms":2500,"sites":{"grpc.client.call":null,"grpc.timer":[10,3]}}"#;

#[test]
fn summary_counts_tests_seeds_and_sites() {
    let mut failed = parse(LINE).unwrap();
    failed.name = "c::d".into();
    failed.failed = true;
    failed.sites.insert("grpc.timer".into(), None);
    let tests = [parse(LINE).unwrap(), failed];
    let (out, missing) = summarize(&tests, &["all".into()]);
    assert!(
        out.contains(
            "**2** simulated tests (1 failed), **4** seeds (2–2 per test), **8** simulations"
        ),
        "{out}"
    );
    assert!(out.contains("**5 s** of virtual time"), "{out}");
    assert!(out.contains("- failed: c::d"), "{out}");
    assert!(out.contains("| `grpc.timer` | 1 | 10 | 3 |"), "{out}");
    assert!(out.contains("| `grpc.client.call` | 0 | 0 | 0 |"), "{out}");
    assert!(out.contains("1 of 2 sites fired."), "{out}");
    assert_eq!(missing, ["grpc.client.call"]);
    let (_, missing) = summarize(&tests, &["grpc.timer".into()]);
    assert!(missing.is_empty());
}

#[test]
fn bad_lines_are_errors() {
    assert!(parse("{").is_err());
    assert!(parse(r#"{"test":"a","sites":{}}"#).is_err());
}

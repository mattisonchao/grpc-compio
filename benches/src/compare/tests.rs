use super::*;

fn line(round: u32, side: &str, name: &str, qps: &str, p99: &str, errors: &str) -> String {
    format!(
        "{round}\t{side}\tRESULT\tgrpc-compio\t{name}\t1024\t16\t{qps}\t10.0\t{p99}\t50.0\t{errors}\n"
    )
}

/// Rounds of `name` with the given head/base throughput ratios, p99
/// equal.
fn rounds(name: &str, ratios: &[f64]) -> String {
    let mut s = String::new();
    for (i, r) in ratios.iter().enumerate() {
        let i = i as u32;
        s += &line(i, "base", name, "10000", "100.0", "0");
        s += &line(i, "head", name, &format!("{}", 10000.0 * r), "100.0", "0");
    }
    s
}

fn verdict(input: &str) -> Verdict {
    let c = compare(input, Thresholds::default()).unwrap();
    assert_eq!(c.len(), 1);
    c[0].verdict
}

#[test]
fn sign_test_tails() {
    assert_eq!(sign_test(0, 0), 1.0);
    assert_eq!(sign_test(0, 8), 1.0);
    assert!((sign_test(8, 8) - 1.0 / 256.0).abs() < 1e-12);
    assert!((sign_test(7, 8) - 9.0 / 256.0).abs() < 1e-12);
    assert!((sign_test(6, 8) - 37.0 / 256.0).abs() < 1e-12);
    assert!((sign_test(5, 5) - 1.0 / 32.0).abs() < 1e-12);
}

#[test]
fn consistent_drop_regresses() {
    let input = rounds("unary", &[0.8, 0.85, 0.82, 0.79, 0.9, 0.81, 0.83, 0.84]);
    assert_eq!(verdict(&input), Verdict::Regressed);
}

#[test]
fn noisy_drop_does_not() {
    // The median is past the threshold, but three rounds disagree.
    let input = rounds("unary", &[0.8, 1.1, 0.82, 1.2, 0.85, 1.05, 0.8, 0.81]);
    let c = &compare(&input, Thresholds::default()).unwrap()[0];
    assert!(c.qps_ratio < 0.9, "{c:?}");
    assert_eq!(c.verdict, Verdict::Ok);
}

#[test]
fn small_consistent_drop_is_ok() {
    let input = rounds("unary", &[0.95; 8]);
    assert_eq!(verdict(&input), Verdict::Ok);
}

#[test]
fn consistent_gain_improves() {
    let input = rounds("unary", &[1.3; 8]);
    assert_eq!(verdict(&input), Verdict::Improved);
}

#[test]
fn p99_rise_regresses_and_fall_improves() {
    let mut up = String::new();
    let mut down = String::new();
    for i in 0..8 {
        up += &line(i, "base", "ping-pong", "1000", "100.0", "0");
        up += &line(i, "head", "ping-pong", "1000", "140.0", "0");
        down += &line(i, "base", "ping-pong", "1000", "100.0", "0");
        down += &line(i, "head", "ping-pong", "1000", "60.0", "0");
    }
    assert_eq!(verdict(&up), Verdict::Regressed);
    assert_eq!(verdict(&down), Verdict::Improved);
}

#[test]
fn head_failures_and_errors_break() {
    let mut failed = rounds("unary", &[1.0; 4]);
    failed += &line(4, "base", "unary", "10000", "100.0", "0");
    failed += &line(4, "head", "unary", "-", "-", "-");
    assert_eq!(verdict(&failed), Verdict::Broken);
    let mut errors = rounds("unary", &[1.0; 4]);
    errors += &line(4, "base", "unary", "10000", "100.0", "0");
    errors += &line(4, "head", "unary", "10000", "100.0", "3");
    assert_eq!(verdict(&errors), Verdict::Broken);
}

#[test]
fn unpaired_and_failed_base_rounds_are_skipped() {
    let mut input = rounds("unary", &[1.0; 3]);
    input += &line(3, "base", "unary", "10000", "100.0", "0");
    input += &line(4, "base", "unary", "-", "-", "-");
    input += &line(4, "head", "unary", "10000", "100.0", "0");
    input += &line(5, "base", "unary", "0", "0", "0");
    input += &line(5, "head", "unary", "10000", "100.0", "0");
    input += "noise that is not a result line\n";
    let c = &compare(&input, Thresholds::default()).unwrap()[0];
    assert_eq!((c.rounds, c.verdict), (3, Verdict::Ok));
}

#[test]
fn no_rounds_is_ok_with_no_numbers() {
    let input = line(0, "base", "unary", "-", "-", "-");
    let c = &compare(&input, Thresholds::default()).unwrap()[0];
    assert_eq!((c.rounds, c.verdict), (0, Verdict::Ok));
    assert!(c.qps_ratio.is_nan());
    assert!(json(std::slice::from_ref(c), &[]).contains("\"qps_ratio\":null"));
}

#[test]
fn rejects_bad_lines() {
    for bad in [
        "x\tbase\tRESULT\tf\tunary\t1\t1\t1\t1\t1\t1\t0",
        "0\tbase\tRESULT\tf\tunary\tx\t1\t1\t1\t1\t1\t0",
        "0\tbase\tRESULT\tf\tunary\t1\tx\t1\t1\t1\t1\t0",
        "0\tmid\tRESULT\tf\tunary\t1\t1\t1\t1\t1\t1\t0",
    ] {
        assert!(compare(bad, Thresholds::default()).is_err(), "{bad}");
    }
}

#[test]
fn workloads_are_separate_and_sorted() {
    let mut input = rounds("unary", &[0.7; 8]);
    input += &rounds("ping-pong", &[1.0; 8]);
    let c = compare(&input, Thresholds::default()).unwrap();
    let names: Vec<_> = c.iter().map(|c| c.workload.name.as_str()).collect();
    assert_eq!(names, ["ping-pong", "unary"]);
    assert!(failed(&c));
    assert!(!failed(&c[..1]));
    let md = markdown(&c, Thresholds::default());
    assert!(
        md.contains("| unary 1024 B c16 | 8 | 10000 | 7000 | 0.700"),
        "{md}"
    );
    assert!(md.contains("| regressed |"));
    let js = json(&c, &[("head", "abc\"\\\u{1}")]);
    assert!(
        js.starts_with("{\"head\":\"abc\\\"\\\\\\u0001\",\"workloads\":["),
        "{js}"
    );
    assert!(js.contains("\"verdict\":\"regressed\""));
    assert!(js.contains("\"verdict\":\"ok\""));
    assert_eq!(median(&mut [3.0, 1.0, 2.0, 4.0]), 2.5);
}

#[test]
fn a_workload_the_base_cannot_run_is_new() {
    let mut input = String::new();
    for i in 0..4 {
        input += &line(i, "base", "unary/forward", "unsupported", "-", "-");
        input += &line(
            i,
            "head",
            "unary/forward",
            &format!("{}", 1000 * (i + 1)),
            "100.0",
            "0",
        );
    }
    let c = &compare(&input, Thresholds::default()).unwrap()[0];
    assert_eq!((c.rounds, c.verdict), (4, Verdict::New));
    assert_eq!(c.head_qps, 2500.0);
    assert!(c.base_qps.is_nan() && c.qps_ratio.is_nan());
    assert!(!failed(std::slice::from_ref(c)));
    let md = markdown(std::slice::from_ref(c), Thresholds::default());
    assert!(
        md.contains("| unary/forward 1024 B c16 | 4 | - | 2500 | - | - | new: no base |"),
        "{md}"
    );
    assert!(!md.contains("NaN"), "{md}");
}

#[test]
fn a_new_workload_whose_client_cannot_run_it_has_no_numbers() {
    let mut input = String::new();
    for i in 0..2 {
        input += &line(i, "base", "unary/forward", "unsupported", "-", "-");
        input += &line(i, "head", "unary/forward", "unsupported", "-", "-");
    }
    let c = &compare(&input, Thresholds::default()).unwrap()[0];
    assert_eq!((c.rounds, c.verdict), (0, Verdict::New));
    let md = markdown(std::slice::from_ref(c), Thresholds::default());
    assert!(md.contains("| 0 | - | - | - | - | new: no base |"), "{md}");
}

#[test]
fn a_workload_only_the_head_cannot_run_is_broken() {
    let mut input = rounds("unary/hop", &[1.0; 3]);
    input += &line(3, "base", "unary/hop", "10000", "100.0", "0");
    input += &line(3, "head", "unary/hop", "unsupported", "-", "-");
    assert_eq!(verdict(&input), Verdict::Broken);
}

use super::*;

fn named(pairs: &[(&str, f64)]) -> HashMap<String, f64> {
    pairs.iter().map(|(k, v)| ((*k).to_owned(), *v)).collect()
}

#[test]
fn ranges() {
    assert!(is_non_negative(0.0));
    assert!(is_non_negative(3.5));
    assert!(!is_non_negative(-0.1));
    assert!(!is_non_negative(f64::NAN));
    assert!(!is_non_negative(f64::INFINITY));

    assert!(is_fraction(0.0));
    assert!(is_fraction(1.0));
    assert!(!is_fraction(1.01));
    assert!(!is_fraction(-0.5));
    assert!(!is_fraction(f64::NAN));
}

#[test]
fn round_trip_through_metadata() {
    let report = OrcaLoadReport {
        cpu_utilization: 0.5,
        utilization: named(&[("gpu", 0.25)]),
        named_metrics: named(&[("queue", 12.0)]),
        ..Default::default()
    };
    let mut metadata = MetadataMap::new();
    assert!(load_report(&metadata).unwrap().is_none());
    metadata.insert_bin(LOAD_REPORT_TRAILER, encode(&report));
    assert_eq!(load_report(&metadata).unwrap(), Some(report));
}

#[test]
fn garbage_is_an_error() {
    let mut metadata = MetadataMap::new();
    // Field 1 says it's a double, but only two bytes follow.
    metadata.insert_bin(
        LOAD_REPORT_TRAILER,
        MetadataValue::from_bytes(&[0x09, 1, 2]),
    );
    assert!(matches!(
        load_report(&metadata),
        Err(LoadReportError::Decode(_))
    ));
}

#[test]
fn call_values_win_and_server_fills_gaps() {
    let mut call = OrcaLoadReport {
        cpu_utilization: 0.9,
        utilization: named(&[("disk", 0.1)]),
        request_cost: named(&[("db", 4.0)]),
        ..Default::default()
    };
    let server = OrcaLoadReport {
        cpu_utilization: 0.2,
        mem_utilization: 0.3,
        application_utilization: 1.5,
        rps_fractional: 100.0,
        eps: 2.0,
        utilization: named(&[("disk", 0.7), ("net", 0.4)]),
        ..Default::default()
    };
    merge(&mut call, &server);
    assert_eq!(
        call,
        OrcaLoadReport {
            cpu_utilization: 0.9,
            mem_utilization: 0.3,
            application_utilization: 1.5,
            rps_fractional: 100.0,
            eps: 2.0,
            utilization: named(&[("disk", 0.1), ("net", 0.4)]),
            request_cost: named(&[("db", 4.0)]),
            ..Default::default()
        }
    );
    assert!(!is_empty(&call));
    assert!(is_empty(&OrcaLoadReport::default()));
}

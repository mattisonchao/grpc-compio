use super::*;

fn params(resolution: f64, max_possible: f64) -> HistogramParams {
    HistogramParams {
        resolution,
        max_possible,
    }
}

#[test]
fn bucket_count_follows_the_parameters() {
    // The driver's usual parameters: 1% resolution up to 60 s.
    let h = Histogram::new(Some(&params(0.01, 60e9)));
    let expected = (60e9f64.ln() / 1.01f64.ln()) as usize + 1;
    assert_eq!(h.len(), expected);
    assert_eq!(expected, 2495);
    assert_eq!(Histogram::new(None).len(), expected);
    assert_eq!(Histogram::new(Some(&params(1.0, 1500.0))).len(), 11);
}

#[test]
fn values_land_in_log_buckets() {
    let mut h = Histogram::new(Some(&params(1.0, 1500.0)));
    // Buckets start at 1, 2, 4, ... 1024 (values here stay off the edges,
    // where rounding decides).
    for x in [0.0, 0.5, 1.0, 1.9, 2.5, 3.9, 4.5, 1000.0, 5000.0] {
        h.add(x);
    }
    let data = h.to_proto();
    assert_eq!(data.bucket[0], 4, "0, 0.5, 1 and 1.9");
    assert_eq!(data.bucket[1], 2, "2.5 and 3.9");
    assert_eq!(data.bucket[2], 1, "4.5");
    assert_eq!(data.bucket[9], 1, "1000");
    assert_eq!(data.bucket[10], 1, "5000, clamped to 1500");
    assert_eq!(data.count, 9.0);
    assert_eq!((data.min_seen, data.max_seen), (0.0, 5000.0));
    assert_eq!(
        data.sum,
        0.0 + 0.5 + 1.0 + 1.9 + 2.5 + 3.9 + 4.5 + 1000.0 + 5000.0
    );
}

#[test]
fn merge_and_reset() {
    let mut a = Histogram::new(None);
    let mut b = Histogram::new(None);
    a.add(1000.0);
    b.add(2000.0);
    b.add(3000.0);
    a.merge(&b);
    assert_eq!(a.to_proto().count, 3.0);
    assert_eq!(a.to_proto().max_seen, 3000.0);
    a.reset();
    assert!(a.is_empty());
    assert_eq!(a.to_proto().bucket.iter().sum::<u32>(), 0);
    assert_eq!(a.to_proto().min_seen, 60e9);
}

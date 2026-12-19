//! Latency histograms in the form gRPC's benchmark driver merges: buckets
//! on a log scale, bucket `i` starting at `(1 + resolution)^i`, enough of
//! them to hold `max_possible`, values clamped to `[1, max_possible]` for
//! bucketing. The driver adds workers' buckets up index by index, so the
//! bucket count must be the one it computes from the same parameters.

use super::pb::{HistogramData, HistogramParams};

/// A latency histogram (values in nanoseconds).
#[derive(Debug, Clone)]
pub struct Histogram {
    one_on_log_multiplier: f64,
    max_possible: f64,
    buckets: Vec<u32>,
    min_seen: f64,
    max_seen: f64,
    sum: f64,
    sum_of_squares: f64,
    count: f64,
}

impl Histogram {
    /// An empty histogram for `params`; gRPC's defaults (1% resolution,
    /// 60 s) when they are unset.
    pub fn new(params: Option<&HistogramParams>) -> Self {
        let (resolution, max_possible) = match params {
            Some(p) if p.resolution > 0.0 && p.max_possible > 1.0 => (p.resolution, p.max_possible),
            _ => (0.01, 60e9),
        };
        let one_on_log_multiplier = 1.0 / (1.0 + resolution).ln();
        let buckets = (max_possible.ln() * one_on_log_multiplier) as usize + 1;
        Histogram {
            one_on_log_multiplier,
            max_possible,
            buckets: vec![0; buckets],
            min_seen: max_possible,
            max_seen: 0.0,
            sum: 0.0,
            sum_of_squares: 0.0,
            count: 0.0,
        }
    }

    /// Records one value.
    pub fn add(&mut self, x: f64) {
        self.sum += x;
        self.sum_of_squares += x * x;
        self.count += 1.0;
        self.min_seen = self.min_seen.min(x);
        self.max_seen = self.max_seen.max(x);
        let clamped = x.clamp(1.0, self.max_possible);
        let bucket =
            ((clamped.ln() * self.one_on_log_multiplier) as usize).min(self.buckets.len() - 1);
        self.buckets[bucket] += 1;
    }

    /// Adds every value of `other`, which must have the same parameters.
    pub fn merge(&mut self, other: &Histogram) {
        for (a, b) in self.buckets.iter_mut().zip(&other.buckets) {
            *a += b;
        }
        self.sum += other.sum;
        self.sum_of_squares += other.sum_of_squares;
        self.count += other.count;
        self.min_seen = self.min_seen.min(other.min_seen);
        self.max_seen = self.max_seen.max(other.max_seen);
    }

    /// The histogram as `HistogramData`.
    pub fn to_proto(&self) -> HistogramData {
        HistogramData {
            bucket: self.buckets.clone(),
            min_seen: self.min_seen,
            max_seen: self.max_seen,
            sum: self.sum,
            sum_of_squares: self.sum_of_squares,
            count: self.count,
        }
    }

    /// Empties the histogram, keeping its parameters.
    pub fn reset(&mut self) {
        self.buckets.iter_mut().for_each(|b| *b = 0);
        self.min_seen = self.max_possible;
        self.max_seen = 0.0;
        self.sum = 0.0;
        self.sum_of_squares = 0.0;
        self.count = 0.0;
    }

    /// The bucket count.
    pub fn len(&self) -> usize {
        self.buckets.len()
    }

    /// Whether nothing was recorded.
    pub fn is_empty(&self) -> bool {
        self.count == 0.0
    }
}

#[cfg(test)]
mod tests {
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
}

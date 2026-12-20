//! Helpers used by several modules.

/// Base64 engines for binary metadata and `grpc-status-details-bin`.
///
/// gRPC writes binary header values unpadded, but peers may send them either
/// way, so both engines accept padded and unpadded input when decoding.
pub(crate) mod base64 {
    use base64::alphabet::STANDARD as ALPHABET;
    use base64::engine::DecodePaddingMode;
    use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig};

    const fn engine(pad_output: bool) -> GeneralPurpose {
        let config = GeneralPurposeConfig::new()
            .with_encode_padding(pad_output)
            .with_decode_padding_mode(DecodePaddingMode::Indifferent);
        GeneralPurpose::new(&ALPHABET, config)
    }

    /// Writes `=` padding; reads input with or without it.
    pub(crate) const STANDARD: GeneralPurpose = engine(true);

    /// Writes no padding; reads input with or without it.
    pub(crate) const STANDARD_NO_PAD: GeneralPurpose = engine(false);

    #[cfg(test)]
    mod tests {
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
    }
}

/// The longest timer handed to compio (or quinn) at once. Kernel timers have
/// limits of their own (macOS's kqueue rejects a century with `EINVAL`), so
/// `rt` reaches a later deadline in steps of at most this.
pub(crate) const LONGEST_TIMER: std::time::Duration =
    std::time::Duration::from_secs(365 * 24 * 60 * 60);

/// With `GRPC_COMPIO_FUZZ_SEEDS=<dir>` set, writes `input` to
/// `<dir>/<target>/`, to seed that fuzz target's corpus from what the tests
/// parse: `just fuzz-seeds`.
#[cfg(test)]
pub(crate) fn record_fuzz_seed(target: &str, input: &[u8]) {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let Some(dir) = std::env::var_os("GRPC_COMPIO_FUZZ_SEEDS") else {
        return;
    };
    let mut hasher = DefaultHasher::new();
    input.hash(&mut hasher);
    let dir = std::path::Path::new(&dir).join(target);
    std::fs::create_dir_all(&dir).expect("create the seed directory");
    std::fs::write(dir.join(format!("{:016x}", hasher.finish())), input).expect("write a seed");
}

/// How far off [`later`] puts a time that overflows the clock: a century,
/// which no timer reaches.
const NEVER: std::time::Duration = std::time::Duration::from_secs(100 * 365 * 24 * 60 * 60);

/// `at` plus `after`, or a century after `at` when the sum overflows the
/// clock. `Instant + Duration` panics on overflow, and a timeout of
/// `Duration::MAX` (from a builder, or a peer's `alt-svc` max age) means
/// "never", not a crash.
pub(crate) fn later(at: std::time::Instant, after: std::time::Duration) -> std::time::Instant {
    at.checked_add(after)
        .unwrap_or_else(|| at + NEVER.min(after))
}

/// `duration` times `factor`, saturating at `Duration::MAX` (zero for a
/// factor that is negative or NaN). `Duration::mul_f64` panics past the
/// maximum, and a configured `Duration::MAX` means "never".
pub(crate) fn scale(duration: std::time::Duration, factor: f64) -> std::time::Duration {
    std::time::Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(
        if factor > 0.0 {
            std::time::Duration::MAX
        } else {
            std::time::Duration::ZERO
        },
    )
}

#[cfg(test)]
mod later_tests {
    use std::time::{Duration, Instant};

    use super::{NEVER, later, scale};

    #[test]
    fn adds_or_saturates_a_century_on() {
        let t0 = Instant::now();
        assert_eq!(
            later(t0, Duration::from_secs(1)),
            t0 + Duration::from_secs(1)
        );
        assert_eq!(later(t0, Duration::MAX), t0 + NEVER);
        assert_eq!(later(t0, Duration::from_secs(u64::MAX / 2)), t0 + NEVER);
    }

    #[test]
    fn scales_or_saturates() {
        let s = Duration::from_secs(10);
        assert_eq!(scale(s, 1.5), Duration::from_secs(15));
        assert_eq!(scale(Duration::MAX, 1.1), Duration::MAX);
        assert_eq!(scale(Duration::MAX, 0.9), Duration::MAX.mul_f64(0.9));
        assert_eq!(scale(s, -1.0), Duration::ZERO);
        assert_eq!(scale(s, f64::NAN), Duration::ZERO);
    }
}

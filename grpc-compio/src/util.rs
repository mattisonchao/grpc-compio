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
    }
}

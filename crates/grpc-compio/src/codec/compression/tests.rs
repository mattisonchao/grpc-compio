use super::*;
use crate::Code;

fn headers(name: &HeaderName, values: &[&'static str]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for v in values {
        map.append(name, HeaderValue::from_static(v));
    }
    map
}

fn enabled(encodings: &[CompressionEncoding]) -> EnabledCompressionEncodings {
    let mut set = EnabledCompressionEncodings::default();
    for &e in encodings {
        set.enable(e);
    }
    set
}

fn all_enabled() -> EnabledCompressionEncodings {
    enabled(CompressionEncoding::ENCODINGS)
}

#[test]
fn nothing_enabled_means_identity_only() {
    let none = EnabledCompressionEncodings::default();
    assert!(none.is_empty());
    assert!(none.into_accept_encoding_header_value().is_none());
    let offer = headers(&ACCEPT_ENCODING_HEADER, &["gzip,zstd,deflate"]);
    assert!(none.accepted_by_peer(&offer).first().is_none());
}

#[test]
fn identity_empty_or_absent_encoding_is_plain() {
    let set = all_enabled();
    for sent in [&[][..], &["identity"], &[""], &["gzip", "identity"]] {
        let map = headers(&ENCODING_HEADER, sent);
        assert_eq!(
            CompressionEncoding::from_encoding_header(&map, set).unwrap(),
            None,
            "{sent:?}"
        );
    }
}

#[test]
fn unsupported_encoding_reports_what_is_accepted() {
    let map = headers(&ENCODING_HEADER, &["snappy"]);
    let err = CompressionEncoding::from_encoding_header(&map, all_enabled()).unwrap_err();
    assert_eq!(err.code(), Code::Unimplemented);
    assert!(err.message().contains("snappy"), "{}", err.message());
    let accepted = err.metadata().get("grpc-accept-encoding").unwrap();
    let accepted = accepted.to_str().unwrap();
    assert!(accepted.ends_with("identity"), "{accepted}");
    for e in CompressionEncoding::ENCODINGS {
        assert!(accepted.contains(e.as_str()));
    }

    let err =
        CompressionEncoding::from_encoding_header(&map, EnabledCompressionEncodings::default())
            .unwrap_err();
    assert_eq!(
        err.metadata().get("grpc-accept-encoding").unwrap(),
        "identity"
    );
}

#[cfg(feature = "gzip")]
#[test]
fn built_in_yet_disabled_is_refused() {
    let map = headers(&ENCODING_HEADER, &["gzip"]);
    let off = EnabledCompressionEncodings::default();
    let err = CompressionEncoding::from_encoding_header(&map, off).unwrap_err();
    assert_eq!(err.code(), Code::Unimplemented);

    let mut on = off;
    on.enable(CompressionEncoding::Gzip);
    assert_eq!(
        CompressionEncoding::from_encoding_header(&map, on).unwrap(),
        Some(CompressionEncoding::Gzip)
    );
    assert_eq!(CompressionEncoding::Gzip.to_string(), "gzip");
    assert_eq!(CompressionEncoding::Gzip.into_header_value(), "gzip");
}

#[cfg(all(feature = "gzip", feature = "deflate", feature = "zstd"))]
#[test]
fn enable_and_pop_keep_order() {
    use CompressionEncoding::*;
    let mut set = EnabledCompressionEncodings::default();
    set.enable(Zstd);
    set.enable(Gzip);
    set.enable(Zstd);
    assert_eq!(
        set.into_accept_encoding_header_value().unwrap(),
        "zstd,gzip,identity"
    );
    set.enable(Deflate);
    assert!(set.is_enabled(Deflate));
    assert_eq!(set.pop(), Some(Deflate));
    assert_eq!(set.pop(), Some(Gzip));
    assert!(!set.is_enabled(Gzip));
    assert_eq!(set.pop(), Some(Zstd));
    assert_eq!(set.pop(), None);
    assert!(set.is_empty());
}

#[cfg(all(feature = "gzip", feature = "zstd"))]
#[test]
fn peer_preference_decides_among_enabled() {
    use CompressionEncoding::*;
    let mut set = EnabledCompressionEncodings::default();
    set.enable(Gzip);
    set.enable(Zstd);

    let pick = |values: &[&'static str], set| {
        EnabledCompressionEncodings::accepted_by_peer(
            set,
            &headers(&ACCEPT_ENCODING_HEADER, values),
        )
        .first()
    };
    assert_eq!(pick(&["br, zstd ,gzip"], set), Some(Zstd));
    assert_eq!(pick(&["identity", "gzip"], set), Some(Gzip));
    assert_eq!(pick(&["br,identity"], set), None);
    assert_eq!(pick(&[], set), None);

    let mut gzip_only = EnabledCompressionEncodings::default();
    gzip_only.enable(Gzip);
    assert_eq!(pick(&["zstd,gzip"], gzip_only), Some(Gzip));
}

#[test]
fn level_none_or_nothing_usable_is_identity() {
    use CompressionLevel::*;
    assert_eq!(CompressionLevel::default(), None);
    assert!(None < Low && Low < Medium && Medium < High);
    let nothing = EnabledCompressionEncodings::default();
    for level in [None, Low, Medium, High] {
        assert_eq!(level.pick(nothing), Option::None, "{level:?}");
    }
    assert_eq!(None.pick(all_enabled()), Option::None);
}

#[cfg(all(feature = "gzip", feature = "deflate", feature = "zstd"))]
#[test]
fn levels_pick_by_rank_among_usable() {
    use CompressionEncoding::*;
    use CompressionLevel::{High, Low, Medium};
    let set = |encodings: &[CompressionEncoding]| enabled(encodings);
    // Enabled order doesn't matter, only rank.
    let three = set(&[Zstd, Gzip, Deflate]);
    assert_eq!(Low.pick(three), Some(Gzip));
    assert_eq!(Medium.pick(three), Some(Deflate));
    assert_eq!(High.pick(three), Some(Zstd));
    let two = set(&[Zstd, Gzip]);
    assert_eq!(Low.pick(two), Some(Gzip));
    assert_eq!(Medium.pick(two), Some(Zstd));
    assert_eq!(High.pick(two), Some(Zstd));
    let one = set(&[Deflate]);
    for level in [Low, Medium, High] {
        assert_eq!(level.pick(one), Some(Deflate));
    }
}

#[cfg(all(feature = "gzip", feature = "zstd"))]
#[test]
fn accepted_by_peer_keeps_the_peer_order() {
    use CompressionEncoding::*;
    let ours = enabled(&[Gzip, Zstd]);
    let offer = headers(&ACCEPT_ENCODING_HEADER, &["br,zstd", "identity, gzip,zstd"]);
    let both = ours.accepted_by_peer(&offer);
    assert_eq!(
        both.into_accept_encoding_header_value().unwrap(),
        "zstd,gzip,identity"
    );
    assert_eq!(both.first(), Some(Zstd));
    let none = EnabledCompressionEncodings::default().accepted_by_peer(&offer);
    assert!(none.is_empty() && none.first().is_none());
}

#[test]
fn compressed_messages_come_back_intact() {
    let text = b"the quick brown fox ".repeat(200);
    for &e in CompressionEncoding::ENCODINGS {
        let packed = compress(e, &text).unwrap();
        assert!(packed.len() < text.len(), "{e}");
        assert_eq!(decompress(e, &packed, text.len()).unwrap(), text[..], "{e}");
        assert_eq!(
            decompress(e, &compress(e, b"").unwrap(), 0).unwrap(),
            b""[..]
        );
    }
}

#[test]
fn output_over_the_limit_is_resource_exhausted() {
    let zeros = vec![0u8; 1 << 20];
    for &e in CompressionEncoding::ENCODINGS {
        let packed = compress(e, &zeros).unwrap();
        let err = decompress(e, &packed, zeros.len() - 1).unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted, "{e}");
        assert!(decompress(e, &packed, zeros.len()).is_ok());
    }
}

#[test]
fn corrupt_input_is_internal() {
    for &e in CompressionEncoding::ENCODINGS {
        let err = decompress(e, b"\x13\x37 definitely not compressed", 1024).unwrap_err();
        assert_eq!(err.code(), Code::Internal, "{e}");
    }
}

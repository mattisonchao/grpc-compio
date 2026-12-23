use super::*;
use crate::routing::RouteKey;

fn target() -> RemoteTarget {
    RemoteTarget::new(Authority::from_static("owner.example:7000"))
        .with_slot(SlotId::new(3))
        .with_range(KeyRange::new(RouteKey::from(0x10), RouteKey::from(0x20)))
}

#[test]
fn the_redirect_status_is_unavailable_with_the_target_in_its_trailers() {
    let status = target().to_status();
    assert_eq!(status.code(), Code::Unavailable);
    let trailers = status.metadata();
    assert_eq!(trailers.get(TO).unwrap(), "owner.example:7000");
    assert_eq!(trailers.get(SLOT).unwrap(), "3");
    assert_eq!(trailers.get(RANGE).unwrap(), "10..20");
}

#[test]
fn a_redirect_status_reads_back_as_its_target() {
    assert_eq!(
        RemoteTarget::from_status(&target().to_status()),
        Some(target())
    );
    let bare = RemoteTarget::new(Authority::from_static("10.0.0.1:443"));
    let status = bare.to_status();
    assert_eq!(status.metadata().get(SLOT), None);
    assert_eq!(status.metadata().get(RANGE), None);
    assert_eq!(RemoteTarget::from_status(&status), Some(bare));
}

#[test]
fn the_accessors_name_what_was_given() {
    let target = target();
    assert_eq!(target.addr().as_str(), "owner.example:7000");
    assert_eq!(target.slot(), Some(SlotId::new(3)));
    assert_eq!(
        target.range(),
        Some(KeyRange::new(RouteKey::from(0x10), RouteKey::from(0x20)))
    );
}

#[test]
fn only_an_unavailable_status_redirects() {
    let redirect = target().to_status();
    let other = Status::with_metadata(Code::Internal, "no", redirect.metadata().clone());
    assert_eq!(RemoteTarget::from_status(&other), None);
    assert_eq!(
        RemoteTarget::from_status(&Status::unavailable("down")),
        None
    );
}

/// Trailers with one redirect entry set to `value`, the rest well formed.
fn with(name: &'static str, value: &'static str) -> MetadataMap {
    let mut trailers = target().to_status().metadata().clone();
    trailers.insert(name, MetadataValue::from_static(value));
    trailers
}

#[test]
fn a_malformed_redirect_is_none() {
    for (name, value) in [
        (TO, "owner.example"),
        (TO, "not a host"),
        (SLOT, "-1"),
        (SLOT, "x"),
        (RANGE, "20"),
        (RANGE, "x..y"),
    ] {
        assert_eq!(
            RemoteTarget::from_metadata(&with(name, value)),
            None,
            "{name}: {value}"
        );
    }
    let mut no_target = target().to_status().metadata().clone();
    no_target.remove(TO);
    assert_eq!(RemoteTarget::from_metadata(&no_target), None);
}

#[test]
fn the_opt_in_header_must_say_one() {
    let mut headers = http::HeaderMap::new();
    assert!(!follows_redirects(&headers));
    headers.insert(OPT_IN, http::HeaderValue::from_static("0"));
    assert!(!follows_redirects(&headers));
    headers.insert(OPT_IN, http::HeaderValue::from_static("1"));
    assert!(follows_redirects(&headers));
}

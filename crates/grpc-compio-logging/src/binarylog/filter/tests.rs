use super::*;

fn parse(s: &str) -> Filter {
    s.parse().unwrap_or_else(|e| panic!("{s:?}: {e}"))
}

fn limits(h: usize, m: usize) -> Option<Limits> {
    Some(Limits {
        header_bytes: h,
        message_bytes: m,
    })
}

const ALL: usize = usize::MAX;

#[test]
fn everything() {
    let f = parse("*");
    assert_eq!(f.limits("/a.B/C"), Some(Limits::FULL));
    assert_eq!(f.limits("a.B/C"), Some(Limits::FULL));
    assert!(!f.is_empty());
}

#[test]
fn empty_logs_nothing() {
    for s in ["", "  "] {
        let f = parse(s);
        assert!(f.is_empty());
        assert_eq!(f.limits("/a.B/C"), None);
    }
}

#[test]
fn limit_forms() {
    for (suffix, want) in [
        ("", limits(ALL, ALL)),
        ("{h}", limits(ALL, 0)),
        ("{h:256}", limits(256, 0)),
        ("{m}", limits(0, ALL)),
        ("{m:128}", limits(0, 128)),
        ("{h;m}", limits(ALL, ALL)),
        ("{h:10;m}", limits(10, ALL)),
        ("{h;m:20}", limits(ALL, 20)),
        ("{h:10;m:20}", limits(10, 20)),
        ("{h:0;m:0}", limits(0, 0)),
    ] {
        for pattern in ["*", "a.B/*", "a.B/C"] {
            let f = parse(&format!("{pattern}{suffix}"));
            assert_eq!(f.limits("/a.B/C"), want, "{pattern}{suffix}");
        }
    }
}

#[test]
fn method_beats_service_beats_all() {
    let f = parse("*{h:1},a.B/*{h:2},a.B/C{h:3},-a.B/D");
    assert_eq!(f.limits("/a.B/C"), limits(3, 0));
    assert_eq!(f.limits("/a.B/E"), limits(2, 0));
    assert_eq!(f.limits("/a.B/D"), None);
    assert_eq!(f.limits("/x.Y/Z"), limits(1, 0));
    // Order in the list doesn't matter.
    let g = parse("-a.B/D,a.B/C{h:3},a.B/*{h:2},*{h:1}");
    assert_eq!(f, g);
}

#[test]
fn without_all_only_named_methods() {
    let f = parse("a.B/*, c.D/E{m:5}");
    assert_eq!(f.limits("/a.B/X"), Some(Limits::FULL));
    assert_eq!(f.limits("/c.D/E"), limits(0, 5));
    assert_eq!(f.limits("/c.D/F"), None);
    assert_eq!(f.limits("/x.Y/Z"), None);
}

#[test]
fn only_exclusions_log_nothing() {
    let f = parse("-a.B/C");
    assert!(f.is_empty());
    assert_eq!(f.limits("/a.B/C"), None);
    assert_eq!(f.limits("/a.B/D"), None);
}

#[test]
fn duplicates_fail() {
    for s in [
        "*,*",
        "*{h},*{m}",
        "a.B/*,a.B/*{h}",
        "a.B/C,a.B/C",
        "a.B/C,-a.B/C",
        "-a.B/C,-a.B/C",
    ] {
        assert!(
            matches!(s.parse::<Filter>(), Err(FilterError::Duplicate(_))),
            "{s}"
        );
    }
}

#[test]
fn bad_exclusions_fail() {
    for s in ["-a.B/C{h}", "-a.B/*", "-a.B/C{m:1}"] {
        assert!(
            matches!(s.parse::<Filter>(), Err(FilterError::BadExclusion(_))),
            "{s}"
        );
    }
}

#[test]
fn malformed_fail() {
    for s in [
        "-*",
        "a.B",
        "/a.B/C",
        "a.B/",
        "a.B/C/D",
        "a.B/C{",
        "a.B/C{}",
        "a.B/C{x}",
        "a.B/C{h:}",
        "a.B/C{h:-1}",
        "a.B/C{h:1;}",
        "a.B/C{m;h}",
        "a.B/C{h;m;h}",
        "a.B/C{h}x",
        "a.B/C{h:99999999999999999999999}",
        "*,",
        ",*",
        "a B/C",
    ] {
        assert!(
            matches!(s.parse::<Filter>(), Err(FilterError::Invalid(_))),
            "{s}: {:?}",
            s.parse::<Filter>()
        );
    }
}

#[test]
fn limits_display_as_suffixes() {
    for (l, s) in [
        (limits(ALL, 0), "{h}"),
        (limits(3, 0), "{h:3}"),
        (limits(0, ALL), "{m}"),
        (limits(ALL, ALL), "{h;m}"),
        (limits(1, 2), "{h:1;m:2}"),
    ] {
        assert_eq!(l.unwrap().to_string(), s);
        assert_eq!(parse(&format!("*{s}")).limits("a.B/C"), l);
    }
}

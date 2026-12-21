use super::*;

fn pattern(s: &str) -> MethodPattern {
    s.parse().unwrap()
}

#[test]
fn patterns() {
    assert!(pattern("*").matches("/a.B/C"));
    assert!(pattern("a.B/*").matches("/a.B/C"));
    assert!(pattern("a.B/*").matches("a.B/C"));
    assert!(!pattern("a.B/*").matches("/a.BB/C"));
    assert!(pattern("a.B/C").matches("/a.B/C"));
    assert!(!pattern("a.B/C").matches("/a.B/D"));
    for bad in [
        "", "a.B", "/a.B/C", "a.B/", "*/C", "a.B/C/D", "a B/C", "-a.B/C/",
    ] {
        assert!(bad.parse::<MethodPattern>().is_err(), "{bad}");
    }
    for s in ["*", "a.B/*", "a.B/C"] {
        assert_eq!(pattern(s).to_string(), s);
    }
}

#[test]
fn first_matching_rule_wins() {
    let config = Config::new()
        .server(Rule::exclude([pattern("a.B/Secret")]))
        .server(Rule::new([pattern("a.B/*")]).payloads(10, 20))
        .server(Rule::all().events(Events::NONE.with(EventKind::Cancel)));
    assert!(config.server_rule("/a.B/Secret").is_none());
    assert_eq!(config.server_rule("/a.B/C").unwrap().max_metadata_bytes, 10);
    let other = config.server_rule("/x.Y/Z").unwrap();
    assert!(other.events.contains(EventKind::Cancel));
    assert!(!other.events.contains(EventKind::ClientHeader));
    assert!(config.client_rule("/a.B/C").is_none(), "no client rules");
}

#[test]
fn events_set() {
    let set: Events = [EventKind::ClientHeader, EventKind::Cancel]
        .into_iter()
        .collect();
    assert!(set.contains(EventKind::ClientHeader));
    assert!(!set.contains(EventKind::ServerHeader));
    assert!(!set.without(EventKind::Cancel).contains(EventKind::Cancel));
    for kind in EventKind::ALL {
        assert!(Events::ALL.contains(kind));
        assert!(!Events::NONE.contains(kind));
        assert_eq!(kind.as_str().parse::<EventKind>().unwrap(), kind);
    }
    assert_eq!(format!("{set:?}"), "{ClientHeader, Cancel}");
}

#[test]
fn json() {
    let config = Config::from_json(
        r#"{
                "client_rpc_events": [
                    {"methods": ["a.B/C", "d.E/*"], "exclude": true},
                    {"methods": ["*"], "max_metadata_bytes": 4096, "max_message_bytes": 128,
                     "events": ["CLIENT_HEADER", "SERVER_TRAILER"]}
                ],
                "project_id": "ignored"
            }"#,
    )
    .unwrap();
    assert!(config.server.is_empty());
    assert_eq!(config.client.len(), 2);
    assert!(config.client_rule("/a.B/C").is_none());
    assert!(config.client_rule("/d.E/F").is_none());
    let rule = config.client_rule("/a.B/D").unwrap();
    assert_eq!(
        (rule.max_metadata_bytes, rule.max_message_bytes),
        (4096, 128)
    );
    assert_eq!(
        rule.events,
        [EventKind::ClientHeader, EventKind::ServerTrailer]
            .into_iter()
            .collect()
    );
    // Defaults: every event, no payload bytes.
    let config = Config::from_json(r#"{"server_rpc_events": [{"methods": ["*"]}]}"#).unwrap();
    assert_eq!(config.server, [Rule::all()]);
    assert_eq!(Config::from_json("{}").unwrap(), Config::new());
}

#[test]
fn bad_json() {
    for (json, want) in [
        ("[", "json"),
        ("[]", "json"),
        (r#"{"client_rpc_events": {}}"#, "json"),
        (r#"{"client_rpc_events": [1]}"#, "json"),
        (r#"{"client_rpc_events": [{"methods": "*"}]}"#, "json"),
        (r#"{"client_rpc_events": [{"methods": [1]}]}"#, "json"),
        (
            r#"{"client_rpc_events": [{"methods": ["*"], "exclude": 1}]}"#,
            "json",
        ),
        (
            r#"{"client_rpc_events": [{"methods": ["*"], "max_message_bytes": -1}]}"#,
            "json",
        ),
        (r#"{"client_rpc_events": [{"methods": ["a.B"]}]}"#, "method"),
        (
            r#"{"server_rpc_events": [{"methods": ["*"], "events": ["NOPE"]}]}"#,
            "event",
        ),
    ] {
        let err = Config::from_json(json).unwrap_err();
        let kind = match err {
            ConfigError::Json(_) => "json",
            ConfigError::Method(_) => "method",
            ConfigError::Event(_) => "event",
        };
        assert_eq!(kind, want, "{json}: {err}");
    }
}

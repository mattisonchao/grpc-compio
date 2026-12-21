use super::*;

fn parsed(json: &str) -> Result<Parsed, Vec<(String, String)>> {
    let Value::Object(config) = serde_json::from_str(json).unwrap() else {
        panic!("an object");
    };
    let mut errors = FieldErrors::default();
    parse(&config, "grpclb", &mut errors).ok_or_else(|| {
        errors
            .iter()
            .map(|(f, e)| (f.to_owned(), e.to_owned()))
            .collect()
    })
}

#[test]
fn defaults_to_round_robin_and_no_service_name() {
    let p = parsed("{}").unwrap();
    assert_eq!(p.child_policy, ChildPolicy::RoundRobin);
    assert_eq!(p.service_name, None);
    assert_eq!(
        parsed(r#"{"childPolicy": null, "serviceName": null}"#).unwrap(),
        p
    );
}

#[test]
fn takes_the_first_supported_child_policy() {
    let p = parsed(r#"{"childPolicy": [{"weird": {}}, {"pick_first": {}}, {"round_robin": {}}], "serviceName": "svc"}"#)
        .unwrap();
    assert_eq!(p.child_policy, ChildPolicy::PickFirst);
    assert_eq!(p.service_name.as_deref(), Some("svc"));
    let p = parsed(r#"{"childPolicy": [{"round_robin": {}}, {"pick_first": {}}]}"#).unwrap();
    assert_eq!(p.child_policy, ChildPolicy::RoundRobin);
    let p = parsed(r#"{"childPolicy": [{"weird": {}}]}"#).unwrap();
    assert_eq!(p.child_policy, ChildPolicy::RoundRobin);
}

#[test]
fn rejects_fields_of_the_wrong_type() {
    assert_eq!(
        parsed(r#"{"childPolicy": {}, "serviceName": 3}"#).unwrap_err(),
        [
            ("grpclb.childPolicy".to_owned(), "must be a list".to_owned()),
            (
                "grpclb.serviceName".to_owned(),
                "must be a string".to_owned()
            ),
        ]
    );
    assert_eq!(
        parsed(r#"{"childPolicy": [{"a": {}, "b": {}}]}"#).unwrap_err(),
        [(
            "grpclb.childPolicy".to_owned(),
            "each entry must be an object with one policy".to_owned()
        )]
    );
}

#[test]
fn child_policy_lists() {
    assert_eq!(
        ChildPolicy::RoundRobin.json().to_string(),
        r#"[{"round_robin":{}}]"#
    );
    assert_eq!(
        ChildPolicy::PickFirst.json().to_string(),
        r#"[{"pick_first":{}}]"#
    );
}

use super::*;

fn parse(json: &str) -> Result<Rc<dyn LbConfig>, ServiceConfigError> {
    Registry::default().parse(&serde_json::from_str(json).unwrap())
}

fn errors(json: &str) -> Vec<(String, String)> {
    parse(json)
        .unwrap_err()
        .field_errors()
        .map(|(f, e)| (f.to_owned(), e.to_owned()))
        .collect()
}

#[test]
fn first_known_policy_wins() {
    let config =
        parse(r#"[{"unknown_policy": {}}, {"round_robin": {}}, {"pick_first": {}}]"#).unwrap();
    assert_eq!(config.name(), "round_robin");
}

#[test]
fn no_known_policy_is_an_error() {
    assert_eq!(
        errors(r#"[{"unknown_policy": {}}]"#),
        [(
            "loadBalancingConfig".to_owned(),
            "no supported load balancing policy".to_owned()
        )]
    );
    assert_eq!(errors("[]")[0].1, "no supported load balancing policy");
}

#[test]
fn malformed_entries_are_errors() {
    assert_eq!(errors("{}")[0].1, "is not an array");
    assert_eq!(
        errors(r#"[{"round_robin": {}, "pick_first": {}}]"#)[0],
        (
            "loadBalancingConfig[0]".to_owned(),
            "must have exactly one field, the policy name".to_owned()
        )
    );
    assert_eq!(
        errors(r#"[{"round_robin": 1}]"#)[0].0,
        "loadBalancingConfig[0].round_robin"
    );
}

#[test]
fn invalid_config_of_the_chosen_policy_is_not_skipped() {
    let e = errors(r#"[{"least_request_experimental": {"choiceCount": 1}}, {"round_robin": {}}]"#);
    assert_eq!(
        e[0].0,
        "loadBalancingConfig[0].least_request_experimental.choiceCount"
    );
}

#[test]
fn service_config_selects_a_policy() {
    let registry = Registry::default();
    let sc = r#"{"loadBalancingConfig": [{"ring_hash_experimental": {}}]}"#
        .parse::<ServiceConfig>()
        .unwrap();
    assert_eq!(
        registry.select(&sc).unwrap().unwrap().name(),
        "ring_hash_experimental"
    );
    let sc = r#"{"loadBalancingPolicy": "ROUND_ROBIN"}"#.parse::<ServiceConfig>().unwrap();
    assert_eq!(registry.select(&sc).unwrap().unwrap().name(), "round_robin");
    let sc = r#"{"loadBalancingPolicy": "nope"}"#.parse::<ServiceConfig>().unwrap();
    assert!(registry.select(&sc).is_err());
    // priority needs a config, so it can't be named alone.
    let sc = r#"{"loadBalancingPolicy": "priority_experimental"}"#
        .parse::<ServiceConfig>()
        .unwrap();
    assert!(registry.select(&sc).is_err());
    let sc = "{}".parse::<ServiceConfig>().unwrap();
    assert!(registry.select(&sc).unwrap().is_none());
}

#[test]
fn registers_every_builtin() {
    let registry = Registry::default();
    for name in [
        "pick_first",
        "round_robin",
        "ring_hash_experimental",
        "least_request_experimental",
        "weighted_round_robin",
        "outlier_detection_experimental",
        "priority_experimental",
        "weighted_target_experimental",
        "random_subsetting_experimental",
        "wrr_locality_experimental",
    ] {
        assert!(registry.get(name).is_some(), "{name}");
    }
}

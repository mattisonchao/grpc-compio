//! Ported test tables. Each names the upstream test it came from; where our
//! result differs from upstream's, a comment says why.

use std::time::Duration;

use super::duration::{self, ProtoDuration};
use super::*;

/// What parsing a config should give.
enum Want {
    /// Success, and the given lookups find these method configs.
    Ok(Vec<(&'static str, Option<MethodConfig>)>),
    /// This exact error message.
    Err(&'static str),
    /// An error message starting with this.
    ErrPrefix(&'static str),
}

struct Case {
    name: &'static str,
    json: &'static str,
    want: Want,
}

fn run(cases: Vec<Case>) {
    for case in cases {
        let got = ServiceConfig::parse(case.json);
        match (&case.want, got) {
            (Want::Ok(lookups), Ok(config)) => {
                for (path, want) in lookups {
                    assert_eq!(
                        config.method_config(path),
                        want.as_ref(),
                        "{}: lookup of {path}",
                        case.name
                    );
                }
            }
            (Want::Err(want), Err(err)) => assert_eq!(err.to_string(), *want, "{}", case.name),
            (Want::ErrPrefix(want), Err(err)) => {
                assert!(err.to_string().starts_with(want), "{}: {err}", case.name)
            }
            (_, got) => panic!("{}: unexpected result {got:?}", case.name),
        }
    }
}

fn timeout(secs: u64) -> MethodConfig {
    MethodConfig {
        timeout: Some(Duration::from_secs(secs)),
        ..MethodConfig::default()
    }
}

fn wait_for_ready(b: bool) -> MethodConfig {
    MethodConfig {
        wait_for_ready: Some(b),
        ..MethodConfig::default()
    }
}

/// From gRPC C++ test/core/service_config/service_config_test.cc
/// (`ServiceConfigTest`). The C++ cases use test-only parsers
/// (`method_param`, `global_param`); here unknown fields are ignored and
/// `timeout` stands in for the per-method value.
#[test]
fn cpp_service_config_test() {
    run(vec![
        Case {
            name: "JsonParseError",
            json: "",
            want: Want::ErrPrefix("JSON parsing failed"),
        },
        Case {
            name: "EmptyConfig",
            json: "{}",
            want: Want::Ok(vec![("/TestServ/TestMethod", None)]),
        },
        Case {
            name: "SkipMethodConfigWithNoNameOrEmptyName",
            json: r#"{"methodConfig": [
                {"method_param":1, "timeout":"1s"},
                {"name":[], "method_param":1, "timeout":"1s"},
                {"name":[{"service":"TestServ"}], "method_param":2, "timeout":"2s"}
            ]}"#,
            want: Want::Ok(vec![("/TestServ/TestMethod", Some(timeout(2)))]),
        },
        Case {
            name: "ErrorDuplicateMethodConfigNames",
            json: r#"{"methodConfig": [
                {"name":[{"service":"TestServ"}]},
                {"name":[{"service":"TestServ"}]}
            ]}"#,
            want: Want::Err(
                "errors validating service config: [field:methodConfig[1].name[0] \
                 error:multiple method configs for path /TestServ/]",
            ),
        },
        Case {
            name: "ErrorDuplicateMethodConfigNamesWithNullMethod",
            json: r#"{"methodConfig": [
                {"name":[{"service":"TestServ","method":null}]},
                {"name":[{"service":"TestServ"}]}
            ]}"#,
            want: Want::Err(
                "errors validating service config: [field:methodConfig[1].name[0] \
                 error:multiple method configs for path /TestServ/]",
            ),
        },
        Case {
            name: "ErrorDuplicateMethodConfigNamesWithEmptyMethod",
            json: r#"{"methodConfig": [
                {"name":[{"service":"TestServ","method":""}]},
                {"name":[{"service":"TestServ"}]}
            ]}"#,
            want: Want::Err(
                "errors validating service config: [field:methodConfig[1].name[0] \
                 error:multiple method configs for path /TestServ/]",
            ),
        },
        Case {
            name: "ErrorDuplicateDefaultMethodConfigs",
            json: r#"{"methodConfig": [{"name":[{}]}, {"name":[{}]}]}"#,
            want: Want::Err(
                "errors validating service config: [field:methodConfig[1].name[0] \
                 error:duplicate default method config]",
            ),
        },
        Case {
            name: "ErrorDuplicateDefaultMethodConfigsWithNullService",
            json: r#"{"methodConfig": [{"name":[{"service":null}]}, {"name":[{}]}]}"#,
            want: Want::Err(
                "errors validating service config: [field:methodConfig[1].name[0] \
                 error:duplicate default method config]",
            ),
        },
        Case {
            name: "ErrorDuplicateDefaultMethodConfigsWithEmptyService",
            json: r#"{"methodConfig": [{"name":[{"service":""}]}, {"name":[{}]}]}"#,
            want: Want::Err(
                "errors validating service config: [field:methodConfig[1].name[0] \
                 error:duplicate default method config]",
            ),
        },
        Case {
            name: "ValidMethodConfig",
            json: r#"{"methodConfig": [{"name":[{"service":"TestServ"}]}]}"#,
            want: Want::Ok(vec![(
                "/TestServ/TestMethod",
                Some(MethodConfig::default()),
            )]),
        },
        Case {
            name: "Parser1BasicTest1 (unknown global field is ignored)",
            json: r#"{"global_param":5}"#,
            want: Want::Ok(vec![("/TestServ/TestMethod", None)]),
        },
    ]);
}

/// From gRPC C++ test/core/client_channel/client_channel_service_config_test.cc
/// (`ClientChannelParserTest`): the per-method fields of the client channel
/// parser. The load-balancing cases wait for LB policy parsing.
#[test]
fn cpp_client_channel_service_config_test() {
    run(vec![
        Case {
            name: "ValidTimeout",
            json: r#"{"methodConfig": [{
                "name": [{"service": "TestServ", "method": "TestMethod"}],
                "timeout": "5s"
            }]}"#,
            want: Want::Ok(vec![("/TestServ/TestMethod", Some(timeout(5)))]),
        },
        Case {
            name: "InvalidTimeout",
            json: r#"{"methodConfig": [{
                "name": [{"service": "service", "method": "method"}],
                "timeout": "5sec"
            }]}"#,
            want: Want::Err(
                "errors validating service config: [field:methodConfig[0].timeout \
                 error:Not a duration (no s suffix)]",
            ),
        },
        Case {
            name: "ValidWaitForReady",
            json: r#"{"methodConfig": [{
                "name": [{"service": "TestServ", "method": "TestMethod"}],
                "waitForReady": true
            }]}"#,
            want: Want::Ok(vec![("/TestServ/TestMethod", Some(wait_for_ready(true)))]),
        },
        Case {
            name: "InvalidWaitForReady",
            json: r#"{"methodConfig": [{
                "name": [{"service": "service", "method": "method"}],
                "waitForReady": "true"
            }]}"#,
            want: Want::Err(
                "errors validating service config: [field:methodConfig[0].waitForReady \
                 error:is not a boolean]",
            ),
        },
    ]);
}

/// From grpc-go service_config_test.go (`TestParseLoadBalancer`,
/// `TestParseWaitForReady`, `TestParseTimeOut`, `TestParseMsgSize`,
/// `TestParseDefaultMethodConfig`, `TestParseMethodConfigDuplicatedName`).
#[test]
fn go_service_config_test() {
    let foo_bar = |name: &'static str, json: &'static str, want: MethodConfig| Case {
        name,
        json,
        want: Want::Ok(vec![("/foo/Bar", Some(want))]),
    };
    run(vec![
        Case {
            name: "TestParseLoadBalancer/0",
            json: r#"{
                "loadBalancingPolicy": "round_robin",
                "methodConfig": [{"name": [{"service": "foo", "method": "Bar"}], "waitForReady": true}]
            }"#,
            want: Want::Ok(vec![("/foo/Bar", Some(wait_for_ready(true)))]),
        },
        Case {
            name: "TestParseLoadBalancer/1",
            json: r#"{
                "loadBalancingPolicy": 1,
                "methodConfig": [{"name": [{"service": "foo", "method": "Bar"}], "waitForReady": false}]
            }"#,
            want: Want::Err(
                "errors validating service config: [field:loadBalancingPolicy error:is not a string]",
            ),
        },
        foo_bar(
            "TestParseWaitForReady/0",
            r#"{"methodConfig": [{"name": [{"service": "foo", "method": "Bar"}], "waitForReady": true}]}"#,
            wait_for_ready(true),
        ),
        foo_bar(
            "TestParseWaitForReady/1",
            r#"{"methodConfig": [{"name": [{"service": "foo", "method": "Bar"}], "waitForReady": false}]}"#,
            wait_for_ready(false),
        ),
        Case {
            name: "TestParseWaitForReady/2",
            json: r#"{"methodConfig": [
                {"name": [{"service": "foo", "method": "Bar"}], "waitForReady": fall},
                {"name": [{"service": "foo", "method": "Bar"}], "waitForReady": true}
            ]}"#,
            want: Want::ErrPrefix("JSON parsing failed"),
        },
        foo_bar(
            "TestParseTimeOut/0",
            r#"{"methodConfig": [{"name": [{"service": "foo", "method": "Bar"}], "timeout": "1s"}]}"#,
            timeout(1),
        ),
        Case {
            name: "TestParseTimeOut/1",
            json: r#"{"methodConfig": [{"name": [{"service": "foo", "method": "Bar"}], "timeout": "3c"}]}"#,
            want: Want::Err(
                "errors validating service config: [field:methodConfig[0].timeout \
                 error:Not a duration (no s suffix)]",
            ),
        },
        Case {
            name: "TestParseTimeOut/2",
            json: r#"{"methodConfig": [
                {"name": [{"service": "foo", "method": "Bar"}], "timeout": "3c"},
                {"name": [{"service": "foo", "method": "Bar"}], "timeout": "1s"}
            ]}"#,
            want: Want::Err(
                "errors validating service config: [field:methodConfig[0].timeout \
                 error:Not a duration (no s suffix); field:methodConfig[1].name[0] \
                 error:multiple method configs for path /foo/Bar]",
            ),
        },
        foo_bar(
            "TestParseMsgSize/0",
            r#"{"methodConfig": [{
                "name": [{"service": "foo", "method": "Bar"}],
                "maxRequestMessageBytes": 1024,
                "maxResponseMessageBytes": 2048
            }]}"#,
            MethodConfig {
                max_request_message_bytes: Some(1024),
                max_response_message_bytes: Some(2048),
                ..MethodConfig::default()
            },
        ),
        // grpc-go also rejects the sizes given as strings; proto3 JSON and
        // gRPC C++ accept them, so only the duplicate name is an error here.
        Case {
            name: "TestParseMsgSize/1",
            json: r#"{"methodConfig": [
                {"name": [{"service": "foo", "method": "Bar"}],
                 "maxRequestMessageBytes": "1024", "maxResponseMessageBytes": "2048"},
                {"name": [{"service": "foo", "method": "Bar"}],
                 "maxRequestMessageBytes": 1024, "maxResponseMessageBytes": 2048}
            ]}"#,
            want: Want::Err(
                "errors validating service config: [field:methodConfig[1].name[0] \
                 error:multiple method configs for path /foo/Bar]",
            ),
        },
        Case {
            name: "TestParseDefaultMethodConfig/0",
            json: r#"{"methodConfig": [{"name": [{}], "waitForReady": true}]}"#,
            want: Want::Ok(vec![("/any/Method", Some(wait_for_ready(true)))]),
        },
        Case {
            name: "TestParseDefaultMethodConfig/1",
            json: r#"{"methodConfig": [{"name": [{"service": null}], "waitForReady": true}]}"#,
            want: Want::Ok(vec![("/any/Method", Some(wait_for_ready(true)))]),
        },
        Case {
            name: "TestParseDefaultMethodConfig/2",
            json: r#"{"methodConfig": [{"name": [{"service": ""}], "waitForReady": true}]}"#,
            want: Want::Ok(vec![("/any/Method", Some(wait_for_ready(true)))]),
        },
        Case {
            name: "TestParseDefaultMethodConfig/3",
            json: r#"{"methodConfig": [{"name": [{"method": "Bar"}], "waitForReady": true}]}"#,
            want: Want::Err(
                "errors validating service config: [field:methodConfig[0].name[0] \
                 error:method name populated without service name]",
            ),
        },
        Case {
            name: "TestParseDefaultMethodConfig/4",
            json: r#"{"methodConfig": [{"name": [{"service": "", "method": "Bar"}], "waitForReady": true}]}"#,
            want: Want::Err(
                "errors validating service config: [field:methodConfig[0].name[0] \
                 error:method name populated without service name]",
            ),
        },
        Case {
            name: "TestParseMethodConfigDuplicatedName",
            json: r#"{"methodConfig": [{"name": [{"service": "foo"}, {"service": "foo"}], "waitForReady": true}]}"#,
            want: Want::Err(
                "errors validating service config: [field:methodConfig[0].name[1] \
                 error:multiple method configs for path /foo/]",
            ),
        },
    ]);
}

/// From grpc-go internal/serviceconfig/duration_test.go
/// (`TestDuration_MarshalUnmarshal`). grpc-go clamps to the range of a
/// Go `time.Duration`; we keep the exact value, since a `Duration` holds
/// the full proto range. The `123s` case (not a JSON string) is covered by
/// [`durations_must_be_strings`].
#[test]
fn go_duration_test() {
    let ok = |negative, secs, nanos| {
        Ok(ProtoDuration {
            negative,
            magnitude: Duration::new(secs, nanos),
        })
    };
    let cases: Vec<(&str, Result<ProtoDuration, &str>)> = vec![
        // Basic values.
        ("1s", ok(false, 1, 0)),
        ("-100.700s", ok(true, 100, 700_000_000)),
        (".050s", ok(false, 0, 50_000_000)),
        ("-.001s", ok(true, 0, 1_000_000)),
        ("-0.200s", ok(true, 0, 200_000_000)),
        ("+1.5s", ok(false, 1, 500_000_000)),
        ("+.5s", ok(false, 0, 500_000_000)),
        // Positive near / out of bounds.
        ("9223372036s", ok(false, 9_223_372_036, 0)),
        ("9223372037s", ok(false, 9_223_372_037, 0)),
        (
            "9223372036.854775807s",
            ok(false, 9_223_372_036, 854_775_807),
        ),
        (
            "9223372036.854775808s",
            ok(false, 9_223_372_036, 854_775_808),
        ),
        ("315576000000s", ok(false, 315_576_000_000, 0)),
        (
            "315576000001s",
            Err("Not a duration (seconds out of range)"),
        ),
        // Negative near / out of bounds.
        ("-9223372036s", ok(true, 9_223_372_036, 0)),
        ("-9223372037s", ok(true, 9_223_372_037, 0)),
        (
            "-9223372036.854775808s",
            ok(true, 9_223_372_036, 854_775_808),
        ),
        (
            "-9223372036.854775809s",
            ok(true, 9_223_372_036, 854_775_809),
        ),
        ("-315576000000s", ok(true, 315_576_000_000, 0)),
        (
            "-315576000001s",
            Err("Not a duration (seconds out of range)"),
        ),
        // Parse errors.
        ("5m", Err("Not a duration (no s suffix)")),
        (
            "5.3.2s",
            Err("Not a duration (not a decimal number of seconds)"),
        ),
        (
            "x.3s",
            Err("Not a duration (not a decimal number of seconds)"),
        ),
        (
            "3.xs",
            Err("Not a duration (not a decimal number of seconds)"),
        ),
        (
            "3.1234567890s",
            Err("Not a duration (too many digits after decimal)"),
        ),
        (".s", Err("Not a duration (no digits)")),
        ("s", Err("Not a duration (no digits)")),
        // Signs are only permitted as a single leading character.
        (
            "1.+5s",
            Err("Not a duration (not a decimal number of seconds)"),
        ),
        (
            "1.-5s",
            Err("Not a duration (not a decimal number of seconds)"),
        ),
        (
            "-1.-5s",
            Err("Not a duration (not a decimal number of seconds)"),
        ),
        (
            ".-5s",
            Err("Not a duration (not a decimal number of seconds)"),
        ),
        (
            "--1s",
            Err("Not a duration (not a decimal number of seconds)"),
        ),
        (
            "-+1s",
            Err("Not a duration (not a decimal number of seconds)"),
        ),
        (
            "+-1s",
            Err("Not a duration (not a decimal number of seconds)"),
        ),
        (
            "++1s",
            Err("Not a duration (not a decimal number of seconds)"),
        ),
        ("+s", Err("Not a duration (no digits)")),
    ];
    for (text, want) in cases {
        assert_eq!(duration::parse(text), want, "{text}");
    }
}

#[test]
fn durations_must_be_strings() {
    let err =
        ServiceConfig::parse(r#"{"methodConfig": [{"name": [{}], "timeout": 123}]}"#).unwrap_err();
    assert_eq!(
        err.to_string(),
        "errors validating service config: [field:methodConfig[0].timeout error:is not a string]"
    );
}

#[test]
fn negative_timeout_is_rejected() {
    let err = ServiceConfig::parse(r#"{"methodConfig": [{"name": [{}], "timeout": "-1s"}]}"#)
        .unwrap_err();
    assert_eq!(
        err.field_errors().collect::<Vec<_>>(),
        [("methodConfig[0].timeout", "must not be negative")]
    );
}

#[test]
fn lookup_prefers_method_then_service_then_default() {
    let config = ServiceConfig::parse(
        r#"{"methodConfig": [
            {"name": [{}], "timeout": "1s"},
            {"name": [{"service": "s"}], "timeout": "2s"},
            {"name": [{"service": "s", "method": "M"}, {"service": "t", "method": "M"}], "timeout": "3s"}
        ]}"#,
    )
    .unwrap();
    let lookup = |path| config.method_config(path).and_then(MethodConfig::timeout);
    let secs = |n| Some(Duration::from_secs(n));
    assert_eq!(lookup("/s/M"), secs(3));
    assert_eq!(lookup("/t/M"), secs(3));
    assert_eq!(lookup("/s/Other"), secs(2));
    assert_eq!(lookup("/t/Other"), secs(1));
    assert_eq!(lookup("/u/M"), secs(1));
    // A malformed path only matches the default.
    assert_eq!(lookup("s/M"), secs(1));
    assert_eq!(lookup(""), secs(1));
}

#[test]
fn every_error_is_reported() {
    let err = ServiceConfig::parse(
        r#"{
            "loadBalancingConfig": {},
            "methodConfig": [{
                "name": [{"service": "s"}, 7],
                "timeout": "1",
                "waitForReady": 1,
                "maxRequestMessageBytes": -1,
                "maxResponseMessageBytes": []
            }]
        }"#,
    )
    .unwrap_err();
    assert_eq!(
        err.field_errors().collect::<Vec<_>>(),
        [
            ("loadBalancingConfig", "is not an array"),
            (
                "methodConfig[0].maxRequestMessageBytes",
                "failed to parse non-negative number"
            ),
            ("methodConfig[0].maxResponseMessageBytes", "is not a number"),
            ("methodConfig[0].name[1]", "is not an object"),
            ("methodConfig[0].timeout", "Not a duration (no s suffix)"),
            ("methodConfig[0].waitForReady", "is not a boolean"),
        ]
    );
}

#[test]
fn load_balancing_config_is_kept_as_json() {
    let config = ServiceConfig::parse(r#"{"loadBalancingConfig": [{"round_robin": {}}]}"#).unwrap();
    assert_eq!(
        config.load_balancing_config(),
        Some(&serde_json::json!([{"round_robin": {}}]))
    );
    assert_eq!(config.load_balancing_policy(), None);
}

#[test]
fn top_level_must_be_an_object() {
    let err = ServiceConfig::parse("[]").unwrap_err();
    assert_eq!(
        err.to_string(),
        "errors validating service config: [field: error:is not an object]"
    );
}

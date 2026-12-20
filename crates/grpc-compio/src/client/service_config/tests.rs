//! Ported test tables. Each names the upstream test it came from; where our
//! result differs from upstream's, a comment says why.

use std::time::Duration;

use super::duration::{self, ProtoDuration};
use super::*;
use crate::Code;

/// What parsing a config should give.
enum Want {
    /// Success, and the given lookups find these method configs.
    Ok(Vec<(&'static str, Option<MethodConfig>)>),
    /// This exact error message.
    Err(&'static str),
    /// Success, and this check passes.
    Check(fn(&ServiceConfig)),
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
        let got = case.json.parse::<ServiceConfig>();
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
            (Want::Check(check), Ok(config)) => check(&config),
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
    let err = r#"{"methodConfig": [{"name": [{}], "timeout": 123}]}"#
        .parse::<ServiceConfig>()
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "errors validating service config: [field:methodConfig[0].timeout error:is not a string]"
    );
}

#[test]
fn negative_timeout_is_rejected() {
    let err = r#"{"methodConfig": [{"name": [{}], "timeout": "-1s"}]}"#
        .parse::<ServiceConfig>()
        .unwrap_err();
    assert_eq!(
        err.field_errors().collect::<Vec<_>>(),
        [("methodConfig[0].timeout", "must not be negative")]
    );
}

#[test]
fn lookup_prefers_method_then_service_then_default() {
    let config = r#"{"methodConfig": [
            {"name": [{}], "timeout": "1s"},
            {"name": [{"service": "s"}], "timeout": "2s"},
            {"name": [{"service": "s", "method": "M"}, {"service": "t", "method": "M"}], "timeout": "3s"}
        ]}"#.parse::<ServiceConfig>()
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
    let err = r#"{
            "loadBalancingConfig": {},
            "methodConfig": [{
                "name": [{"service": "s"}, 7],
                "timeout": "1",
                "waitForReady": 1,
                "maxRequestMessageBytes": -1,
                "maxResponseMessageBytes": []
            }]
        }"#
    .parse::<ServiceConfig>()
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
    let config =
        r#"{"loadBalancingConfig": [{"round_robin": {}}]}"#.parse::<ServiceConfig>().unwrap();
    assert_eq!(
        config.load_balancing_config(),
        Some(&serde_json::json!([{"round_robin": {}}]))
    );
    assert_eq!(config.load_balancing_policy(), None);
}

#[test]
fn top_level_must_be_an_object() {
    let err = "[]".parse::<ServiceConfig>().unwrap_err();
    assert_eq!(
        err.to_string(),
        "errors validating service config: [field: error:is not an object]"
    );
}

/// A retry policy in a method config for `/TestServ/TestMethod`, as the
/// C++ retry tests write them.
macro_rules! retry_config {
    ($policy:literal) => {
        concat!(
            r#"{"methodConfig": [{"name": [{"service": "TestServ", "method": "TestMethod"}], "retryPolicy": "#,
            $policy,
            "}]}"
        )
    };
}

fn retry(
    max_attempts: u32,
    initial_backoff: Duration,
    max_backoff: Duration,
    backoff_multiplier: f64,
    codes: &[Code],
) -> MethodConfig {
    MethodConfig {
        retry_policy: Some(RetryPolicy {
            max_attempts,
            initial_backoff,
            max_backoff,
            backoff_multiplier,
            retryable_status_codes: codes.iter().copied().collect(),
        }),
        ..MethodConfig::default()
    }
}

/// From gRPC C++ test/core/client_channel/retry_service_config_test.cc
/// (`RetryParserTest`). The six `perAttemptRecvTimeout` cases are not
/// ported: that field is a C++ experiment outside gRFC A6.
#[test]
fn cpp_retry_service_config_test() {
    let s = Duration::from_secs;
    run(vec![
        Case {
            name: "ValidRetryThrottling",
            json: r#"{"retryThrottling": {"maxTokens": 2, "tokenRatio": 1.0}}"#,
            want: Want::Check(|config| {
                let throttling = config.retry_throttling().unwrap();
                assert_eq!(throttling.max_tokens(), 2.0);
                assert_eq!(throttling.token_ratio(), 1.0);
            }),
        },
        Case {
            name: "RetryThrottlingMissingFields",
            json: r#"{"retryThrottling": {}}"#,
            want: Want::Err(
                "errors validating service config: [\
                 field:retryThrottling.maxTokens error:field not present; \
                 field:retryThrottling.tokenRatio error:field not present]",
            ),
        },
        // C++ reads maxTokens as an unsigned integer and says "failed to
        // parse non-negative number"; gRFC A6 allows three decimals, so we
        // read a number and check its range.
        Case {
            name: "InvalidRetryThrottlingNegativeMaxTokens",
            json: r#"{"retryThrottling": {"maxTokens": -2, "tokenRatio": 1.0}}"#,
            want: Want::Err(
                "errors validating service config: [\
                 field:retryThrottling.maxTokens error:must be in the range (0, 1000]]",
            ),
        },
        // C++ says "could not parse as a number" (its decimal reader takes
        // no sign).
        Case {
            name: "InvalidRetryThrottlingInvalidTokenRatio",
            json: r#"{"retryThrottling": {"maxTokens": 2, "tokenRatio": -1}}"#,
            want: Want::Err(
                "errors validating service config: [\
                 field:retryThrottling.tokenRatio error:must be greater than 0]",
            ),
        },
        Case {
            name: "ValidRetryPolicy",
            json: retry_config!(
                r#"{"maxAttempts": 3, "initialBackoff": "1s", "maxBackoff": "120s",
                    "backoffMultiplier": 1.6, "retryableStatusCodes": ["ABORTED"]}"#
            ),
            want: Want::Ok(vec![(
                "/TestServ/TestMethod",
                Some(retry(3, s(1), s(120), 1.6, &[Code::Aborted])),
            )]),
        },
        Case {
            name: "InvalidRetryPolicyWrongType",
            json: retry_config!("5"),
            want: Want::Err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy error:is not an object]",
            ),
        },
        Case {
            name: "InvalidRetryPolicyRequiredFieldsMissing",
            json: retry_config!(r#"{"retryableStatusCodes": ["ABORTED"]}"#),
            want: Want::Err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.backoffMultiplier error:field not present; \
                 field:methodConfig[0].retryPolicy.initialBackoff error:field not present; \
                 field:methodConfig[0].retryPolicy.maxAttempts error:field not present; \
                 field:methodConfig[0].retryPolicy.maxBackoff error:field not present]",
            ),
        },
        Case {
            name: "InvalidRetryPolicyMaxAttemptsWrongType",
            json: retry_config!(
                r#"{"maxAttempts": "FOO", "initialBackoff": "1s", "maxBackoff": "120s",
                    "backoffMultiplier": 1.6, "retryableStatusCodes": ["ABORTED"]}"#
            ),
            want: Want::Err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.maxAttempts error:failed to parse number]",
            ),
        },
        Case {
            name: "InvalidRetryPolicyMaxAttemptsBadValue",
            json: retry_config!(
                r#"{"maxAttempts": 1, "initialBackoff": "1s", "maxBackoff": "120s",
                    "backoffMultiplier": 1.6, "retryableStatusCodes": ["ABORTED"]}"#
            ),
            want: Want::Err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.maxAttempts error:must be at least 2]",
            ),
        },
        Case {
            name: "InvalidRetryPolicyInitialBackoffWrongType",
            json: retry_config!(
                r#"{"maxAttempts": 2, "initialBackoff": "1sec", "maxBackoff": "120s",
                    "backoffMultiplier": 1.6, "retryableStatusCodes": ["ABORTED"]}"#
            ),
            want: Want::Err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.initialBackoff error:Not a duration (no s suffix)]",
            ),
        },
        Case {
            name: "InvalidRetryPolicyInitialBackoffBadValue",
            json: retry_config!(
                r#"{"maxAttempts": 2, "initialBackoff": "0s", "maxBackoff": "120s",
                    "backoffMultiplier": 1.6, "retryableStatusCodes": ["ABORTED"]}"#
            ),
            want: Want::Err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.initialBackoff error:must be greater than 0]",
            ),
        },
        Case {
            name: "InvalidRetryPolicyMaxBackoffWrongType",
            json: retry_config!(
                r#"{"maxAttempts": 2, "initialBackoff": "1s", "maxBackoff": "120sec",
                    "backoffMultiplier": 1.6, "retryableStatusCodes": ["ABORTED"]}"#
            ),
            want: Want::Err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.maxBackoff error:Not a duration (no s suffix)]",
            ),
        },
        Case {
            name: "InvalidRetryPolicyMaxBackoffBadValue",
            json: retry_config!(
                r#"{"maxAttempts": 2, "initialBackoff": "1s", "maxBackoff": "0s",
                    "backoffMultiplier": 1.6, "retryableStatusCodes": ["ABORTED"]}"#
            ),
            want: Want::Err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.maxBackoff error:must be greater than 0]",
            ),
        },
        Case {
            name: "InvalidRetryPolicyBackoffMultiplierWrongType",
            json: retry_config!(
                r#"{"maxAttempts": 2, "initialBackoff": "1s", "maxBackoff": "120s",
                    "backoffMultiplier": [], "retryableStatusCodes": ["ABORTED"]}"#
            ),
            want: Want::Err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.backoffMultiplier error:is not a number]",
            ),
        },
        Case {
            name: "InvalidRetryPolicyBackoffMultiplierBadValue",
            json: retry_config!(
                r#"{"maxAttempts": 2, "initialBackoff": "1s", "maxBackoff": "120s",
                    "backoffMultiplier": 0, "retryableStatusCodes": ["ABORTED"]}"#
            ),
            want: Want::Err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.backoffMultiplier error:must be greater than 0]",
            ),
        },
        Case {
            name: "InvalidRetryPolicyEmptyRetryableStatusCodes",
            json: retry_config!(
                r#"{"maxAttempts": 2, "initialBackoff": "1s", "maxBackoff": "120s",
                    "backoffMultiplier": "1.6", "retryableStatusCodes": []}"#
            ),
            want: Want::Err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.retryableStatusCodes error:must be non-empty]",
            ),
        },
        Case {
            name: "InvalidRetryPolicyRetryableStatusCodesWrongType",
            json: retry_config!(
                r#"{"maxAttempts": 2, "initialBackoff": "1s", "maxBackoff": "120s",
                    "backoffMultiplier": "1.6", "retryableStatusCodes": 0}"#
            ),
            want: Want::Err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.retryableStatusCodes error:is not an array]",
            ),
        },
        // C++ takes only names, so it also rejects `2`. gRFC A6 allows the
        // integer form, so `2` (UNKNOWN) is accepted and the list is not
        // empty.
        Case {
            name: "InvalidRetryPolicyRetryableStatusCodesElementsWrongType",
            json: retry_config!(
                r#"{"maxAttempts": 2, "initialBackoff": "1s", "maxBackoff": "120s",
                    "backoffMultiplier": "1.6", "retryableStatusCodes": [true, 2]}"#
            ),
            want: Want::Err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.retryableStatusCodes[0] \
                 error:is not a string or integer]",
            ),
        },
        Case {
            name: "InvalidRetryPolicyUnparsableRetryableStatusCodes",
            json: retry_config!(
                r#"{"maxAttempts": 2, "initialBackoff": "1s", "maxBackoff": "120s",
                    "backoffMultiplier": "1.6", "retryableStatusCodes": ["FOO", "BAR"]}"#
            ),
            want: Want::Err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.retryableStatusCodes error:must be non-empty; \
                 field:methodConfig[0].retryPolicy.retryableStatusCodes[0] \
                 error:failed to parse status code; \
                 field:methodConfig[0].retryPolicy.retryableStatusCodes[1] \
                 error:failed to parse status code]",
            ),
        },
    ]);
}

/// From grpc-go service_config_test.go (`TestParseRetryPolicy`).
#[test]
fn go_parse_retry_policy() {
    macro_rules! foo_retry {
        ($policy:literal) => {
            concat!(
                r#"{"methodConfig": [{"name": [{"service": "foo"}], "retryPolicy": "#,
                $policy,
                "}]}"
            )
        };
    }
    let field_err = |error: &'static str| Want::Err(error);
    run(vec![
        Case {
            name: "valid",
            json: foo_retry!(
                r#"{"maxAttempts": 2, "initialBackoff": "2s", "maxBackoff": "10s",
                    "backoffMultiplier": 2, "retryableStatusCodes": ["UNAVAILABLE"]}"#
            ),
            want: Want::Ok(vec![(
                "/foo/Any",
                Some(retry(
                    2,
                    Duration::from_secs(2),
                    Duration::from_secs(10),
                    2.0,
                    &[Code::Unavailable],
                )),
            )]),
        },
        Case {
            name: "negative maxAttempts",
            json: foo_retry!(
                r#"{"maxAttempts": -1, "initialBackoff": "2s", "maxBackoff": "10s",
                    "backoffMultiplier": 2, "retryableStatusCodes": ["UNAVAILABLE"]}"#
            ),
            want: field_err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.maxAttempts error:must be at least 2]",
            ),
        },
        Case {
            name: "missing maxAttempts",
            json: foo_retry!(
                r#"{"initialBackoff": "2s", "maxBackoff": "10s",
                    "backoffMultiplier": 2, "retryableStatusCodes": ["UNAVAILABLE"]}"#
            ),
            want: field_err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.maxAttempts error:field not present]",
            ),
        },
        Case {
            name: "zero initialBackoff",
            json: foo_retry!(
                r#"{"maxAttempts": 2, "initialBackoff": "0s", "maxBackoff": "10s",
                    "backoffMultiplier": 2, "retryableStatusCodes": ["UNAVAILABLE"]}"#
            ),
            want: field_err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.initialBackoff error:must be greater than 0]",
            ),
        },
        Case {
            name: "zero maxBackoff",
            json: foo_retry!(
                r#"{"maxAttempts": 2, "initialBackoff": "2s", "maxBackoff": "0s",
                    "backoffMultiplier": 2, "retryableStatusCodes": ["UNAVAILABLE"]}"#
            ),
            want: field_err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.maxBackoff error:must be greater than 0]",
            ),
        },
        Case {
            name: "zero backoffMultiplier",
            json: foo_retry!(
                r#"{"maxAttempts": 2, "initialBackoff": "2s", "maxBackoff": "10s",
                    "backoffMultiplier": 0, "retryableStatusCodes": ["UNAVAILABLE"]}"#
            ),
            want: field_err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.backoffMultiplier error:must be greater than 0]",
            ),
        },
        Case {
            name: "no retryable codes",
            json: foo_retry!(
                r#"{"maxAttempts": 2, "initialBackoff": "2s", "maxBackoff": "10s",
                    "backoffMultiplier": 2, "retryableStatusCodes": []}"#
            ),
            want: field_err(
                "errors validating service config: [\
                 field:methodConfig[0].retryPolicy.retryableStatusCodes error:must be non-empty]",
            ),
        },
    ]);
}

#[test]
fn max_attempts_above_the_limit_reads_as_the_limit() {
    let config = retry_config!(
        r#"{"maxAttempts": 9, "initialBackoff": "1s", "maxBackoff": "1s",
            "backoffMultiplier": 1, "retryableStatusCodes": ["UNAVAILABLE"]}"#
    )
    .parse::<ServiceConfig>()
    .unwrap();
    let policy = config
        .method_config("/TestServ/TestMethod")
        .unwrap()
        .retry_policy()
        .unwrap();
    assert_eq!(policy.max_attempts(), MAX_ATTEMPTS_LIMIT);
}

/// gRFC A6: codes are integers or case-insensitive names.
#[test]
fn status_codes_by_name_or_number() {
    let config = retry_config!(
        r#"{"maxAttempts": 2, "initialBackoff": "1s", "maxBackoff": "1s",
            "backoffMultiplier": 1, "retryableStatusCodes": [14, "unavailable", "Aborted", 0]}"#
    )
    .parse::<ServiceConfig>()
    .unwrap();
    let policy = config
        .method_config("/TestServ/TestMethod")
        .unwrap()
        .retry_policy()
        .unwrap();
    assert_eq!(
        policy.retryable_status_codes().collect::<Vec<_>>(),
        [Code::Ok, Code::Aborted, Code::Unavailable]
    );
    let err = retry_config!(
        r#"{"maxAttempts": 2, "initialBackoff": "1s", "maxBackoff": "1s",
            "backoffMultiplier": 1, "retryableStatusCodes": [17, -1, 1.5, "UNAVAILABLE"]}"#
    )
    .parse::<ServiceConfig>()
    .unwrap_err();
    assert_eq!(
        err.field_errors().map(|(f, _)| f).collect::<Vec<_>>(),
        [
            "methodConfig[0].retryPolicy.retryableStatusCodes[0]",
            "methodConfig[0].retryPolicy.retryableStatusCodes[1]",
            "methodConfig[0].retryPolicy.retryableStatusCodes[2]",
        ]
    );
}

#[test]
fn hedging_policy() {
    let config = r#"{"methodConfig": [
            {"name": [{"service": "a"}], "hedgingPolicy": {
                "maxAttempts": 4, "hedgingDelay": "0.5s", "nonFatalStatusCodes": ["UNAVAILABLE", 10]}},
            {"name": [{"service": "b"}], "hedgingPolicy": {"maxAttempts": 3}}
        ]}"#.parse::<ServiceConfig>()
    .unwrap();
    let a = config
        .method_config("/a/M")
        .unwrap()
        .hedging_policy()
        .unwrap();
    assert_eq!(a.max_attempts(), 4);
    assert_eq!(a.hedging_delay(), Duration::from_millis(500));
    assert_eq!(
        a.non_fatal_status_codes().collect::<Vec<_>>(),
        [Code::Aborted, Code::Unavailable]
    );
    let b = config
        .method_config("/b/M")
        .unwrap()
        .hedging_policy()
        .unwrap();
    assert_eq!(b.hedging_delay(), Duration::ZERO);
    assert_eq!(b.non_fatal_status_codes().count(), 0);
    assert!(
        config
            .method_config("/b/M")
            .unwrap()
            .retry_policy()
            .is_none()
    );
}

#[test]
fn invalid_hedging_policy() {
    let err = r#"{"methodConfig": [{"name": [{}], "hedgingPolicy": {
            "maxAttempts": 1, "hedgingDelay": "1", "nonFatalStatusCodes": "UNAVAILABLE"}}]}"#
        .parse::<ServiceConfig>()
        .unwrap_err();
    assert_eq!(
        err.field_errors().collect::<Vec<_>>(),
        [
            (
                "methodConfig[0].hedgingPolicy.hedgingDelay",
                "Not a duration (no s suffix)"
            ),
            (
                "methodConfig[0].hedgingPolicy.maxAttempts",
                "must be at least 2"
            ),
            (
                "methodConfig[0].hedgingPolicy.nonFatalStatusCodes",
                "is not an array"
            ),
        ]
    );
}

#[test]
fn retry_and_hedging_are_mutually_exclusive() {
    let err = r#"{"methodConfig": [{"name": [{}],
            "retryPolicy": {"maxAttempts": 2, "initialBackoff": "1s", "maxBackoff": "1s",
                            "backoffMultiplier": 1, "retryableStatusCodes": [14]},
            "hedgingPolicy": {"maxAttempts": 2}}]}"#
        .parse::<ServiceConfig>()
        .unwrap_err();
    assert_eq!(
        err.field_errors().collect::<Vec<_>>(),
        [(
            "methodConfig[0].hedgingPolicy",
            "cannot be set together with retryPolicy"
        )]
    );
}

/// gRFC A6: maxTokens in (0, 1000]; both fields keep three decimals.
#[test]
fn retry_throttling_limits() {
    let parse = |max: &str, ratio: &str| {
        format!(r#"{{"retryThrottling": {{"maxTokens": {max}, "tokenRatio": {ratio}}}}}"#)
            .parse::<ServiceConfig>()
            .map(|c| *c.retry_throttling().unwrap())
    };
    let t = parse("1000", "0.5466").unwrap();
    assert_eq!((t.max_milli_tokens, t.milli_token_ratio), (1_000_000, 546));
    let t = parse("10.5", "0.546").unwrap();
    assert_eq!((t.max_milli_tokens, t.milli_token_ratio), (10_500, 546));
    assert!(parse("1000.001", "1").is_err());
    assert!(parse("0", "1").is_err());
    assert!(parse("0.0001", "1").is_err());
    assert!(parse("1", "0").is_err());
    assert!(parse("1", "0.0009").is_err());
    assert!(parse("\"5\"", "\"0.1\"").is_ok());
}

#[test]
fn retryable_and_non_fatal_codes() {
    let config = r#"{"methodConfig": [
            {"name": [{"service": "r"}], "retryPolicy": {"maxAttempts": 2, "initialBackoff": "1s",
                "maxBackoff": "1s", "backoffMultiplier": 1, "retryableStatusCodes": ["UNAVAILABLE"]}},
            {"name": [{"service": "h"}], "hedgingPolicy": {"maxAttempts": 2,
                "nonFatalStatusCodes": ["ABORTED"]}}
        ]}"#.parse::<ServiceConfig>()
    .unwrap();
    let retry = config
        .method_config("/r/M")
        .unwrap()
        .retry_policy()
        .unwrap();
    assert!(retry.is_retryable(Code::Unavailable));
    assert!(!retry.is_retryable(Code::Aborted));
    assert!(!retry.is_retryable(Code::Ok));
    let hedging = config
        .method_config("/h/M")
        .unwrap()
        .hedging_policy()
        .unwrap();
    assert!(hedging.is_non_fatal(Code::Aborted));
    assert!(!hedging.is_non_fatal(Code::Unavailable));
}

#[test]
fn health_check_config() {
    let name = |json: &str| {
        json.parse::<ServiceConfig>()
            .map(|c| c.health_check_service_name().map(str::to_owned))
    };
    assert_eq!(name("{}").unwrap(), None);
    assert_eq!(name(r#"{"healthCheckConfig": {}}"#).unwrap(), None);
    assert_eq!(
        name(r#"{"healthCheckConfig": {"serviceName": "echo.Echo"}}"#).unwrap(),
        Some("echo.Echo".to_owned())
    );
    // The empty name checks the server's overall health.
    assert_eq!(
        name(r#"{"healthCheckConfig": {"serviceName": ""}}"#).unwrap(),
        Some(String::new())
    );
    // Unknown fields are ignored.
    assert_eq!(
        name(r#"{"healthCheckConfig": {"serviceName": "a", "other": 1}}"#).unwrap(),
        Some("a".to_owned())
    );
    assert!(name(r#"{"healthCheckConfig": "a"}"#).is_err());
    assert!(name(r#"{"healthCheckConfig": {"serviceName": 7}}"#).is_err());
}

/// A method config entry that is not an object is named.
#[test]
fn a_method_config_entry_must_be_an_object() {
    let err = r#"{"methodConfig": [5]}"#.parse::<ServiceConfig>().unwrap_err();
    assert_eq!(
        err.field_errors().collect::<Vec<_>>(),
        [("methodConfig[0]", "is not an object")]
    );
}

/// Text that is not JSON has no field errors.
#[test]
fn a_json_error_has_no_field_errors() {
    let err = "{".parse::<ServiceConfig>().unwrap_err();
    assert!(matches!(err, ServiceConfigError::Json(_)));
    assert_eq!(err.field_errors().count(), 0);
}

/// Field errors list every error of a field, and know when there are none.
#[test]
fn field_errors_list_several_errors_of_one_field() {
    let mut errors = FieldErrors::default();
    assert!(errors.is_empty());
    errors.add("a", "is wrong");
    errors.add("a", "is also wrong");
    errors.add("b", "is wrong");
    assert!(!errors.is_empty());
    assert_eq!(
        errors.to_string(),
        "field:a errors:[is wrong; is also wrong]; field:b error:is wrong"
    );
    // A top-level field has no path before it.
    assert_eq!(FieldErrors::field("", "methodConfig"), "methodConfig");
}

/// Numbers and integers come as numbers or strings; anything else, or a
/// string that is no number, is an error.
#[test]
fn numbers_and_integers_from_json() {
    use serde_json::json;

    let mut errors = FieldErrors::default();
    assert_eq!(json::number(&json!("1.5"), "n", &mut errors), Some(1.5));
    assert_eq!(json::number(&json!("many"), "n", &mut errors), None);
    assert_eq!(json::integer(&json!(3.0), "i", &mut errors), Some(3));
    assert_eq!(json::integer(&json!(3.5), "i", &mut errors), None);
    assert_eq!(json::integer(&json!(true), "j", &mut errors), None);
    assert_eq!(
        errors.iter().collect::<Vec<_>>(),
        [
            ("i", "failed to parse number"),
            ("j", "is not a number"),
            ("n", "failed to parse number")
        ]
    );
}

/// A set of status codes shows as the codes in it.
#[test]
fn code_sets_show_their_codes() {
    let set: super::policy::CodeSet = [Code::Unavailable, Code::Aborted].into_iter().collect();
    assert_eq!(format!("{set:?}"), "{Aborted, Unavailable}");
}

/// A fresh retry state counts the original attempt.
#[test]
fn a_new_retry_state_has_made_one_attempt() {
    assert_eq!(RetryState::default().attempts(), 1);
}

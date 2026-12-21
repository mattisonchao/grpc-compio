//! Rich error details: each standard type round-trips through a status and
//! through the `grpc-status-details-bin` trailer, unknown details pass
//! through, corrupt ones fail the `check_` readers, and a real call carries
//! them from a server to a client (on compio and on compio-sim).

use std::time::Duration;

use bytes::Bytes;
use grpc_compio::metadata::MetadataMap;
use grpc_compio::{Code, Status};
use grpc_compio_types::pb::{self, bad_request, help, precondition_failure, quota_failure};
use grpc_compio_types::{DetailsError, ErrorDetail, ErrorDetails, RpcStatusExt, StatusExt};
use prost::Message;
use prost_types::Any;

/// One of each standard type, with every field set.
fn every_detail() -> Vec<ErrorDetail> {
    vec![
        pb::RetryInfo {
            retry_delay: Some(prost_types::Duration {
                seconds: 3,
                nanos: 5,
            }),
        }
        .into(),
        pb::DebugInfo {
            stack_entries: vec!["a.rs:1".into(), "b.rs:2".into()],
            detail: "boom".into(),
        }
        .into(),
        pb::QuotaFailure {
            violations: vec![quota_failure::Violation {
                subject: "clientip:10.0.0.1".into(),
                description: "daily limit".into(),
                api_service: "pubsub.googleapis.com".into(),
                quota_metric: "calls".into(),
                quota_id: "per-day".into(),
                quota_dimensions: [("region".to_owned(), "us".to_owned())].into(),
                quota_value: 100,
                future_quota_value: Some(200),
            }],
        }
        .into(),
        pb::ErrorInfo {
            reason: "API_DISABLED".into(),
            domain: "example.com".into(),
            metadata: [("service".to_owned(), "echo".to_owned())].into(),
        }
        .into(),
        pb::PreconditionFailure {
            violations: vec![precondition_failure::Violation {
                r#type: "TOS".into(),
                subject: "example.com".into(),
                description: "terms not accepted".into(),
            }],
        }
        .into(),
        pb::BadRequest {
            field_violations: vec![bad_request::FieldViolation {
                field: "email".into(),
                description: "not an address".into(),
                reason: "INVALID_EMAIL".into(),
                localized_message: Some(pb::LocalizedMessage {
                    locale: "fr".into(),
                    message: "adresse invalide".into(),
                }),
            }],
        }
        .into(),
        pb::RequestInfo {
            request_id: "req-1".into(),
            serving_data: "trace".into(),
        }
        .into(),
        pb::ResourceInfo {
            resource_type: "bucket".into(),
            resource_name: "b1".into(),
            owner: "project:p".into(),
            description: "gone".into(),
        }
        .into(),
        pb::Help {
            links: vec![help::Link {
                description: "docs".into(),
                url: "https://example.com".into(),
            }],
        }
        .into(),
        pb::LocalizedMessage {
            locale: "en-US".into(),
            message: "Try again later.".into(),
        }
        .into(),
    ]
}

/// The status as a client reads it: through the trailer and back.
fn over_the_wire(status: &Status) -> Status {
    let mut headers = http::HeaderMap::new();
    status.add_header(&mut headers).unwrap();
    Status::from_header_map(&headers).unwrap()
}

#[test]
fn every_type_round_trips_alone() {
    for detail in every_detail() {
        let status = Status::with_error_details_vec(Code::Internal, "failed", vec![detail.clone()]);
        for status in [status.clone(), over_the_wire(&status)] {
            assert_eq!(status.code(), Code::Internal);
            assert_eq!(status.message(), "failed");
            assert_eq!(
                status.check_error_details_vec().unwrap(),
                vec![detail.clone()]
            );
            assert_eq!(status.error_details_vec(), vec![detail.clone()]);
            let details = status.check_error_details().unwrap();
            assert_eq!(details, status.error_details());
            assert_eq!(details.clone().into_vec(), vec![detail.clone()]);
            // Exactly one of the typed readers finds it.
            let found = [
                status.retry_info().map(ErrorDetail::from),
                status.debug_info().map(ErrorDetail::from),
                status.quota_failure().map(ErrorDetail::from),
                status.error_info().map(ErrorDetail::from),
                status.precondition_failure().map(ErrorDetail::from),
                status.bad_request().map(ErrorDetail::from),
                status.request_info().map(ErrorDetail::from),
                status.resource_info().map(ErrorDetail::from),
                status.help().map(ErrorDetail::from),
                status.localized_message().map(ErrorDetail::from),
            ];
            let found: Vec<_> = found.into_iter().flatten().collect();
            assert_eq!(found, vec![detail.clone()]);
        }
    }
}

#[test]
fn every_type_together_keeps_its_order() {
    let all = every_detail();
    let status = Status::with_error_details_vec(Code::Unavailable, "down", all.clone());
    let read = over_the_wire(&status);
    assert_eq!(read.check_error_details_vec().unwrap(), all);
    // The struct form holds each and lists them in the variants' order.
    let details = read.check_error_details().unwrap();
    assert_eq!(details.into_vec(), all);
    // And it writes back the same.
    let again = Status::with_error_details(
        Code::Unavailable,
        "down",
        read.check_error_details().unwrap(),
    );
    assert_eq!(again.details(), status.details());
}

#[test]
fn the_rpc_status_carries_the_code_and_message() {
    let status = Status::with_error_details(
        Code::NotFound,
        "no such key",
        ErrorDetails::with_resource_info("key", "k1", "", "missing"),
    );
    let rpc = pb::Status::decode(status.details()).unwrap();
    assert_eq!(rpc.code, Code::NotFound as i32);
    assert_eq!(rpc.message, "no such key");
    assert_eq!(
        rpc.details[0].type_url,
        "type.googleapis.com/google.rpc.ResourceInfo"
    );
    // RpcStatusExt reads the decoded status the same way.
    assert_eq!(rpc.check_error_details().unwrap(), status.error_details());
    assert_eq!(rpc.error_details_vec(), status.error_details_vec());
    assert_eq!(rpc.resource_info().unwrap().resource_name, "k1");
    assert_eq!(rpc.check_error_details_vec().unwrap().len(), 1);
    assert_eq!(rpc.error_details().resource_info().unwrap().owner, "");
}

#[test]
fn no_details_read_as_empty() {
    // A status without details at all, as from a peer that sends none.
    let plain = Status::internal("plain");
    assert!(plain.check_error_details().unwrap().is_empty());
    assert!(plain.check_error_details_vec().unwrap().is_empty());
    assert!(plain.retry_info().is_none());
    // Written with no details: the google.rpc.Status is still there, with
    // the code and message.
    let empty = Status::with_error_details(Code::Aborted, "retry", ErrorDetails::new());
    assert!(!empty.details().is_empty());
    assert!(
        over_the_wire(&empty)
            .check_error_details()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn unknown_details_pass_through() {
    let custom = Any {
        type_url: "type.googleapis.com/acme.Quota".into(),
        value: vec![1, 2, 3],
    };
    let status = Status::with_error_details_vec(
        Code::Internal,
        "x",
        [
            ErrorDetail::Unknown(custom.clone()),
            pb::RequestInfo {
                request_id: "r".into(),
                serving_data: String::new(),
            }
            .into(),
        ],
    );
    let read = over_the_wire(&status);
    let vec = read.check_error_details_vec().unwrap();
    assert_eq!(vec[0], ErrorDetail::Unknown(custom.clone()));
    let details = read.check_error_details().unwrap();
    assert_eq!(details.unknown(), vec![custom.clone()]);
    assert_eq!(details.request_info().unwrap().request_id, "r");
    // into_vec puts the unknown ones last.
    assert_eq!(
        details.into_vec().last(),
        Some(&ErrorDetail::Unknown(custom.clone()))
    );
    assert_eq!(ErrorDetail::Unknown(custom.clone()).into_any(), custom);
}

#[test]
fn the_type_is_the_name_after_the_last_slash() {
    let info = pb::ErrorInfo {
        reason: "R".into(),
        ..Default::default()
    };
    let any = Any {
        type_url: "example.com/types/google.rpc.ErrorInfo".into(),
        value: info.encode_to_vec(),
    };
    assert_eq!(
        ErrorDetail::from_any(any).unwrap(),
        ErrorDetail::ErrorInfo(info)
    );
}

/// `from_any` fails on every standard type whose bytes don't decode, naming
/// the type URL it was given.
#[test]
fn from_any_fails_on_each_standard_type_that_does_not_decode() {
    for name in [
        "RetryInfo",
        "DebugInfo",
        "QuotaFailure",
        "ErrorInfo",
        "PreconditionFailure",
        "BadRequest",
        "RequestInfo",
        "ResourceInfo",
        "Help",
        "LocalizedMessage",
    ] {
        let type_url = format!("type.googleapis.com/google.rpc.{name}");
        // Field 1, length 5, with one byte of the five.
        let any = Any {
            type_url: type_url.clone(),
            value: vec![0x0a, 0x05, 0x01],
        };
        let err = ErrorDetail::from_any(any).unwrap_err();
        match &err {
            DetailsError::Detail { type_url: got, .. } => assert_eq!(got, &type_url, "{name}"),
            other => panic!("{name}: unexpected {other:?}"),
        }
        assert_eq!(
            err.to_string(),
            format!("the status detail of type {type_url} doesn't decode"),
        );
    }
}

#[test]
fn corrupt_details_fail_the_check_readers_only() {
    // Not a google.rpc.Status at all.
    let garbage = Status::with_details(Code::Internal, "x", Bytes::from_static(&[0xff, 0xff]));
    assert!(matches!(
        garbage.check_error_details(),
        Err(DetailsError::Status(_))
    ));
    assert!(matches!(
        garbage.check_error_details_vec(),
        Err(DetailsError::Status(_))
    ));
    assert!(garbage.error_details().is_empty());
    assert!(garbage.error_details_vec().is_empty());

    // A standard type whose bytes don't decode, next to a good one.
    let bad = Any {
        type_url: "type.googleapis.com/google.rpc.BadRequest".into(),
        value: vec![0x0a, 0x05, 0x01],
    };
    let good: ErrorDetail = pb::Help::default().into();
    let rpc = pb::Status {
        code: Code::Internal as i32,
        message: "x".into(),
        details: vec![bad.clone(), good.clone().into_any()],
    };
    let status = Status::with_details(Code::Internal, "x", rpc.encode_to_vec().into());
    let err = status.check_error_details().unwrap_err();
    match &err {
        DetailsError::Detail { type_url, .. } => assert_eq!(type_url, &bad.type_url),
        other => panic!("unexpected {other:?}"),
    }
    assert!(std::error::Error::source(&err).is_some());
    assert_eq!(
        err.to_string(),
        "the status detail of type type.googleapis.com/google.rpc.BadRequest doesn't decode"
    );
    assert!(rpc.check_error_details_vec().is_err());
    // The lossy readers skip it and keep the rest.
    assert_eq!(status.error_details_vec(), [good]);
    assert!(status.bad_request().is_none());
    assert!(status.help().is_some());
    assert_eq!(
        DetailsError::Status(pb::Status::decode(&[0xffu8][..]).unwrap_err()).to_string(),
        "the status details are not a google.rpc.Status"
    );
}

#[test]
fn the_builders_fill_each_type() {
    let mut details = ErrorDetails::with_retry_info(Duration::from_millis(1500));
    details
        .set_debug_info(["frame"], "detail")
        .add_quota_failure_violation("s", "d")
        .add_quota_failure_violation("s2", "d2")
        .set_error_info("REASON", "domain", [("k", "v")])
        .add_precondition_failure_violation("T", "s", "d")
        .add_bad_request_violation("f", "d")
        .set_request_info("id", "data")
        .set_resource_info("t", "n", "o", "d")
        .add_help_link("docs", "https://x")
        .set_localized_message("en", "m");
    let delay = details.retry_info().unwrap().retry_delay.unwrap();
    assert_eq!((delay.seconds, delay.nanos), (1, 500_000_000));
    assert_eq!(details.debug_info().unwrap().stack_entries, ["frame"]);
    assert_eq!(details.quota_failure().unwrap().violations.len(), 2);
    assert_eq!(details.error_info().unwrap().metadata["k"], "v");
    assert_eq!(
        details.precondition_failure().unwrap().violations[0].r#type,
        "T"
    );
    assert_eq!(
        details.bad_request().unwrap().field_violations[0].field,
        "f"
    );
    assert_eq!(details.request_info().unwrap().serving_data, "data");
    assert_eq!(details.resource_info().unwrap().owner, "o");
    assert_eq!(details.help().unwrap().links[0].url, "https://x");
    assert_eq!(details.localized_message().unwrap().locale, "en");
    assert_eq!(details.clone().into_vec().len(), 10);
    assert_eq!(Vec::<ErrorDetail>::from(details.clone()).len(), 10);

    // The one-shot constructors.
    let built = [
        ErrorDetails::with_retry_info(None),
        ErrorDetails::with_debug_info(Vec::<String>::new(), "d"),
        ErrorDetails::with_quota_failure([quota_failure::Violation::default()]),
        ErrorDetails::with_quota_failure_violation("s", "d"),
        ErrorDetails::with_error_info("r", "d", Vec::<(String, String)>::new()),
        ErrorDetails::with_precondition_failure([precondition_failure::Violation::default()]),
        ErrorDetails::with_precondition_failure_violation("t", "s", "d"),
        ErrorDetails::with_bad_request([bad_request::FieldViolation::default()]),
        ErrorDetails::with_bad_request_violation("f", "d"),
        ErrorDetails::with_request_info("i", "s"),
        ErrorDetails::with_resource_info("t", "n", "o", "d"),
        ErrorDetails::with_help([help::Link::default()]),
        ErrorDetails::with_help_link("d", "u"),
        ErrorDetails::with_localized_message("l", "m"),
    ];
    for details in built {
        assert_eq!(details.into_vec().len(), 1);
    }
    assert!(
        ErrorDetails::with_retry_info(None)
            .retry_info()
            .unwrap()
            .retry_delay
            .is_none()
    );

    // set_* replaces, and a delay past protobuf's range is cut.
    let mut details = ErrorDetails::new();
    details
        .set_quota_failure([])
        .set_precondition_failure([])
        .set_bad_request([])
        .set_help([])
        .set_retry_info(Duration::MAX);
    assert!(details.quota_failure().unwrap().violations.is_empty());
    assert!(
        details
            .precondition_failure()
            .unwrap()
            .violations
            .is_empty()
    );
    assert!(details.bad_request().unwrap().field_violations.is_empty());
    assert!(details.help().unwrap().links.is_empty());
    let delay = details.retry_info().unwrap().retry_delay.unwrap();
    assert_eq!((delay.seconds, delay.nanos), (i64::MAX, 999_999_999));
    // A later detail of a type replaces the earlier one.
    let merged: ErrorDetails = [
        ErrorDetail::from(pb::Help::default()),
        ErrorDetails::with_help_link("d", "u").into_vec().remove(0),
    ]
    .into_iter()
    .collect();
    assert_eq!(merged.help().unwrap().links.len(), 1);
}

#[test]
fn metadata_rides_along() {
    let mut metadata = MetadataMap::new();
    metadata.insert("x-extra", "1".parse().unwrap());
    let a = Status::with_error_details_and_metadata(
        Code::Internal,
        "m",
        ErrorDetails::with_help_link("d", "u"),
        metadata.clone(),
    );
    let b = Status::with_error_details_vec_and_metadata(
        Code::Internal,
        "m",
        ErrorDetails::with_help_link("d", "u").into_vec(),
        metadata,
    );
    for status in [a, b] {
        assert_eq!(status.metadata().get("x-extra").unwrap(), "1");
        assert_eq!(status.help().unwrap().links[0].url, "u");
    }
}

// --- end to end ---------------------------------------------------------------

mod e2e {
    use super::*;

    use grpc_compio::Request;
    use grpc_compio::client::{Endpoint, Grpc as Client};
    use grpc_compio::codec::ProstCodec;
    use grpc_compio::rt;
    use grpc_compio::server::{Call, Listener, ListenerOptions, Server, Service};

    /// Fails every call with rich details.
    struct Refuses;

    impl Service for Refuses {
        async fn call(&self, _call: Call) -> Status {
            let mut details = ErrorDetails::with_bad_request_violation("name", "empty");
            details.set_retry_info(Duration::from_secs(2));
            Status::with_error_details(Code::InvalidArgument, "bad request", details)
        }
    }

    #[test]
    fn a_client_reads_the_details_a_server_sends() {
        rt::test(|| async {
            let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            let (stop, stopped) = futures_channel::oneshot::channel::<()>();
            let router = Server::builder().add_service_named("pkg.Refuses", Refuses);
            let server = rt::spawn(router.serve_with_listener(listener, async move {
                let _ = stopped.await;
            }));

            let channel = Endpoint::from_shared(format!("http://{addr}"))
                .unwrap()
                .connect_lazy();
            let status = Client::new(channel)
                .unary(
                    Request::new(()),
                    "/pkg.Refuses/Get",
                    ProstCodec::<(), ()>::default(),
                )
                .await
                .unwrap_err();
            assert_eq!(status.code(), Code::InvalidArgument);
            assert_eq!(status.message(), "bad request");
            let details = status.check_error_details().unwrap();
            assert_eq!(
                details.bad_request().unwrap().field_violations[0].field,
                "name"
            );
            let delay = details.retry_info().unwrap().retry_delay.unwrap();
            assert_eq!(delay.seconds, 2);

            stop.send(()).unwrap();
            server.await.unwrap().unwrap();
        });
    }
}

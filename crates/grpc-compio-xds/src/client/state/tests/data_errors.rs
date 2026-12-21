use super::*;

fn server(features: &[&str]) -> ServerConfig {
    let mut s = ServerConfig::insecure("xds:1");
    s.server_features = features.iter().map(|f| f.to_string()).collect();
    s
}

#[test]
fn data_error_policy_follows_the_guard_and_the_server_features() {
    // gRFC A88 off (the default, as in C++): the A53 feature decides
    // deletions, and the A88 features are not read.
    let all = server(&[
        FEATURE_FAIL_ON_DATA_ERRORS,
        FEATURE_RESOURCE_TIMER_IS_TRANSIENT_ERROR,
    ]);
    assert_eq!(
        DataErrorPolicy::new(&all, false),
        DataErrorPolicy {
            drop_on_deletion: true,
            ..DataErrorPolicy::default()
        }
    );
    assert_eq!(
        DataErrorPolicy::new(&server(&[FEATURE_IGNORE_RESOURCE_DELETION]), false),
        DataErrorPolicy::default()
    );
    // gRFC A88 on: resources are kept unless the server says otherwise,
    // and the A53 feature is ignored.
    assert_eq!(
        DataErrorPolicy::new(&server(&[FEATURE_IGNORE_RESOURCE_DELETION]), true),
        DataErrorPolicy {
            resource_errors: true,
            ..DataErrorPolicy::default()
        }
    );
    assert_eq!(
        DataErrorPolicy::new(&all, true),
        DataErrorPolicy {
            resource_errors: true,
            drop_on_data_error: true,
            drop_on_deletion: true,
            resource_timer_is_transient: true,
        }
    );
}

fn a88(fail_on_data_errors: bool, transient_timer: bool) -> AdsState {
    let mut c = config(false);
    c.data_errors = vec![DataErrorPolicy {
        resource_errors: true,
        drop_on_data_error: fail_on_data_errors,
        drop_on_deletion: fail_on_data_errors,
        resource_timer_is_transient: transient_timer,
    }];
    AdsState::new(c)
}

fn resource_error(name: &str, code: Code) -> ResourceError {
    ResourceError {
        resource_name: Some(ResourceName {
            name: name.into(),
            ..Default::default()
        }),
        error_detail: Some(RpcStatus {
            code: code as i32,
            message: "nope".into(),
            details: vec![],
        }),
    }
}

/// An ACKed listener "l1" with watcher 1.
fn with_l1(s: &mut AdsState, t0: Instant) {
    s.watch(LDS, "l1", 1, t0);
    s.on_response(1, response(LDS, "v1", "n1", vec![listener("l1", "r")]), t0);
    out(s);
}

#[test]
fn a88_data_errors_keep_the_resource_by_default() {
    let t0 = Instant::now();
    let mut s = a88(false, false);
    with_l1(&mut s, t0);
    // A NACK.
    s.on_response(1, response(LDS, "v2", "n2", vec![bad_listener("l1")]), t0);
    let o = out(&mut s);
    assert!(matches!(&o.events[..], [(1, Event::Ambient(e))] if e.code() == Code::InvalidArgument));
    // A deletion: kept.
    s.on_response(1, response(LDS, "v3", "n3", vec![]), t0);
    let o = out(&mut s);
    assert!(matches!(&o.events[..], [(1, Event::Ambient(e))] if e.code() == Code::NotFound));
    assert_eq!(s.dump()[0].status, ResourceStatus::DoesNotExist);
    assert_eq!(
        s.resource_counts()
            .into_keys()
            .map(|k| k.1)
            .collect::<Vec<_>>(),
        ["does_not_exist_but_cached"]
    );
    // Said once.
    s.on_response(1, response(LDS, "v4", "n4", vec![]), t0);
    assert!(out(&mut s).events.is_empty());
    // An error the server reports (xRFC TP3), not NACKed.
    let mut r = response(LDS, "v5", "n5", vec![]);
    r.resource_errors = vec![
        resource_error("l1", Code::PermissionDenied),
        resource_error("unknown", Code::NotFound),
        ResourceError::default(),
    ];
    s.on_response(1, r, t0);
    let o = out(&mut s);
    assert!(matches!(
        &o.events[..],
        [(1, Event::Ambient(e))] if e.code() == Code::PermissionDenied && e.message().contains("nope")
    ));
    // Only the malformed one is NACKed.
    let nack = o.sent[0].error_detail.as_ref().unwrap();
    assert_eq!(nack.message, "resource_errors 2: resource_name unset");
    let d = &s.dump()[0];
    assert_eq!(d.status, ResourceStatus::ReceivedError);
    assert!(d.raw.is_some());
    assert_eq!(
        s.resource_counts()
            .into_keys()
            .map(|k| k.1)
            .collect::<Vec<_>>(),
        ["received_error_but_cached"]
    );
    // A new watcher hears the resource, then the error.
    s.watch(LDS, "l1", 2, t0);
    let o = out(&mut s);
    assert!(matches!(
        &o.events[..],
        [(2, Event::Resource(_)), (2, Event::Ambient(_))]
    ));
}

#[test]
fn a88_fail_on_data_errors_drops_the_resource() {
    let t0 = Instant::now();
    // A NACK.
    let mut s = a88(true, false);
    with_l1(&mut s, t0);
    s.on_response(1, response(LDS, "v2", "n2", vec![bad_listener("l1")]), t0);
    let o = out(&mut s);
    assert!(matches!(&o.events[..], [(1, Event::Error(e))] if e.code() == Code::InvalidArgument));
    let d = &s.dump()[0];
    assert_eq!((d.status, d.raw.is_none()), (ResourceStatus::Nacked, true));
    assert_eq!(
        s.resource_counts()
            .into_keys()
            .map(|k| k.1)
            .collect::<Vec<_>>(),
        ["nacked"]
    );
    // An error the server reports: NOT_FOUND and PERMISSION_DENIED drop
    // the resource, other codes don't.
    for (code, dropped) in [
        (Code::NotFound, true),
        (Code::PermissionDenied, true),
        (Code::Internal, false),
    ] {
        let mut s = a88(true, false);
        with_l1(&mut s, t0);
        let mut r = response(LDS, "v2", "n2", vec![listener("l1", "r")]);
        r.resource_errors = vec![resource_error("l1", code)];
        // The resource and an error for it in one response: the error
        // comes last and wins.
        s.on_response(1, r, t0);
        let o = out(&mut s);
        let last = &o.events.last().unwrap().1;
        assert_eq!(matches!(last, Event::Error(_)), dropped, "{code:?}");
        assert_eq!(matches!(last, Event::Ambient(_)), !dropped, "{code:?}");
        assert_eq!(
            s.resource_counts()
                .into_keys()
                .map(|k| k.1)
                .collect::<Vec<_>>(),
            [if dropped {
                "received_error"
            } else {
                "received_error_but_cached"
            }]
        );
    }
    // An error without a non-OK status is NACKed, and changes nothing.
    let mut s = a88(true, false);
    s.watch(LDS, "l1", 1, t0);
    out(&mut s);
    let mut r = response(LDS, "v1", "n1", vec![]);
    r.resource_errors = vec![
        ResourceError {
            error_detail: None,
            ..resource_error("l1", Code::Ok)
        },
        resource_error("l1", Code::Ok),
    ];
    s.on_response(1, r, t0);
    let o = out(&mut s);
    assert!(o.events.is_empty());
    assert_eq!(
        o.sent[0].error_detail.as_ref().unwrap().message,
        "resource_errors 0: l1: error_detail must be non-OK; \
             resource_errors 1: l1: error_detail must be non-OK"
    );
    assert_eq!(o.updates, [(LDS, 0, 2)]);
    assert_eq!(s.dump()[0].status, ResourceStatus::Requested);
    // A deletion.
    let mut s = a88(true, false);
    with_l1(&mut s, t0);
    s.on_response(1, response(LDS, "v2", "n2", vec![]), t0);
    assert!(matches!(&out(&mut s).events[..], [(1, e)] if not_found(e)));
}

#[test]
fn without_a88_errors_the_server_reports_are_ignored() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    with_l1(&mut s, t0);
    let mut r = response(LDS, "v2", "n2", vec![listener("l1", "r")]);
    r.resource_errors = vec![resource_error("l1", Code::NotFound)];
    s.on_response(1, r, t0);
    assert!(out(&mut s).events.is_empty());
    assert_eq!(s.dump()[0].status, ResourceStatus::Acked);
}

#[test]
fn a88_transient_resource_timer() {
    let t0 = Instant::now();
    let mut s = a88(false, true);
    s.watch(LDS, "slow", 1, t0);
    s.on_stream_connected(1, t0);
    out(&mut s);
    // Twice as long.
    assert_eq!(s.poll_timeout(), Some(t0 + 2 * DNE));
    s.on_timer(t0 + DNE);
    assert!(out(&mut s).events.is_empty());
    s.on_timer(t0 + 2 * DNE);
    let o = out(&mut s);
    assert!(matches!(&o.events[..], [(1, Event::Error(e))] if e.code() == Code::Unavailable));
    assert_eq!(s.dump()[0].status, ResourceStatus::Timeout);
    assert_eq!(
        s.resource_counts()
            .into_keys()
            .map(|k| k.1)
            .collect::<Vec<_>>(),
        ["timeout"]
    );
}

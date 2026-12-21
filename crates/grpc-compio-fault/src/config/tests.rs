use grpc_compio::metadata::MetadataValue;

use super::*;

fn headers(pairs: &[(&'static str, &'static str)]) -> MetadataMap {
    let mut m = MetadataMap::new();
    for (k, v) in pairs {
        m.insert(*k, MetadataValue::from_static(v));
    }
    m
}

fn delay(source: DelaySource, percentage: FractionalPercent) -> FaultConfig {
    FaultConfig {
        delay: Some(FaultDelay { source, percentage }),
        ..FaultConfig::default()
    }
}

fn abort(source: AbortSource, percentage: FractionalPercent) -> FaultConfig {
    FaultConfig {
        abort: Some(FaultAbort { source, percentage }),
        ..FaultConfig::default()
    }
}

/// Decides with every draw returning `draw`.
fn decide(config: &FaultConfig, m: &MetadataMap, draw: u32) -> Fault {
    config.decide(m, &mut |n| {
        assert!(draw < n, "draw {draw} out of 0..{n}");
        draw
    })
}

const MS: Duration = Duration::from_millis(1);

#[test]
fn fixed_delay_by_percentage() {
    let c = delay(
        DelaySource::Fixed(5 * MS),
        FractionalPercent::from_percent(30),
    );
    let none = MetadataMap::new();
    assert_eq!(decide(&c, &none, 29).delay, Some(5 * MS));
    assert_eq!(decide(&c, &none, 30).delay, None);
    let c = delay(
        DelaySource::Fixed(5 * MS),
        FractionalPercent {
            numerator: 1,
            denominator: Denominator::Million,
        },
    );
    assert_eq!(decide(&c, &none, 0).delay, Some(5 * MS));
    assert_eq!(decide(&c, &none, 1).delay, None);
    // Every call: no draw needed.
    let c = delay(
        DelaySource::Fixed(5 * MS),
        FractionalPercent::from_percent(200),
    );
    assert!(c.decide(&none, &mut |_| unreachable!()).delay.is_some());
    let c = delay(
        DelaySource::Fixed(5 * MS),
        FractionalPercent::from_percent(0),
    );
    assert!(c.decide(&none, &mut |_| unreachable!()).is_none());
}

#[test]
fn header_delay() {
    let c = delay(DelaySource::Header, FractionalPercent::from_percent(50));
    assert_eq!(decide(&c, &MetadataMap::new(), 0).delay, None, "no header");
    let m = headers(&[(DELAY_HEADER, "250")]);
    assert_eq!(decide(&c, &m, 49).delay, Some(250 * MS));
    assert_eq!(decide(&c, &m, 50).delay, None);
    for bad in ["-1", "x", "1.5", ""] {
        let m = headers(&[(DELAY_HEADER, bad)]);
        assert_eq!(decide(&c, &m, 0).delay, None, "{bad:?}");
    }
    // The percentage header caps the configured numerator.
    let m = headers(&[(DELAY_HEADER, "10"), (DELAY_PERCENTAGE_HEADER, "20")]);
    assert_eq!(decide(&c, &m, 19).delay, Some(10 * MS));
    assert_eq!(decide(&c, &m, 20).delay, None);
    let m = headers(&[(DELAY_HEADER, "10"), (DELAY_PERCENTAGE_HEADER, "90")]);
    assert_eq!(decide(&c, &m, 50).delay, None, "not above the config");
}

#[test]
fn aborts() {
    let all = FractionalPercent::all();
    let none = MetadataMap::new();
    let status = |c: &FaultConfig, m: &MetadataMap| decide(c, m, 0).abort.map(|s| s.code());
    assert_eq!(
        status(&abort(AbortSource::Grpc(Code::Aborted), all), &none),
        Some(Code::Aborted)
    );
    for (http, code) in [
        (400, Code::Internal),
        (401, Code::Unauthenticated),
        (403, Code::PermissionDenied),
        (404, Code::Unimplemented),
        (429, Code::Unavailable),
        (503, Code::Unavailable),
        (500, Code::Unknown),
    ] {
        assert_eq!(
            status(&abort(AbortSource::Http(http), all), &none),
            Some(code)
        );
    }
    let c = abort(AbortSource::Header, all);
    assert_eq!(status(&c, &none), None, "no header");
    let m = headers(&[(ABORT_HTTP_HEADER, "503")]);
    assert_eq!(status(&c, &m), Some(Code::Unavailable));
    let m = headers(&[(ABORT_HTTP_HEADER, "503"), (ABORT_GRPC_HEADER, "7")]);
    assert_eq!(
        status(&c, &m),
        Some(Code::PermissionDenied),
        "gRPC header wins"
    );
    let m = headers(&[(ABORT_GRPC_HEADER, "17")]);
    assert_eq!(status(&c, &m), None, "not a code");
    let c = abort(AbortSource::Header, FractionalPercent::from_percent(100));
    let m = headers(&[(ABORT_GRPC_HEADER, "14"), (ABORT_PERCENTAGE_HEADER, "0")]);
    assert_eq!(status(&c, &m), None, "capped to nothing");
}

#[test]
fn delay_and_abort_draw_separately() {
    let c = FaultConfig {
        delay: Some(FaultDelay {
            source: DelaySource::Fixed(MS),
            percentage: FractionalPercent::from_percent(50),
        }),
        abort: Some(FaultAbort {
            source: AbortSource::Grpc(Code::Unavailable),
            percentage: FractionalPercent::from_percent(50),
        }),
        max_active_faults: None,
    };
    let mut draws = [10, 90].into_iter();
    let fault = c.decide(&MetadataMap::new(), &mut |_| draws.next().unwrap());
    assert_eq!(fault.delay, Some(MS));
    assert!(fault.abort.is_none());
    let mut draws = [90, 10].into_iter();
    let fault = c.decide(&MetadataMap::new(), &mut |_| draws.next().unwrap());
    assert_eq!(fault.delay, None);
    assert!(fault.abort.is_some());
}

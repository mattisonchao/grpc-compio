use futures_util::{FutureExt, StreamExt};

use super::*;

fn ask(interval: Option<Duration>) -> Request<OrcaLoadReportRequest> {
    Request::new(OrcaLoadReportRequest {
        report_interval: interval.map(|d| d.try_into().unwrap()),
        request_cost_names: Vec::new(),
    })
}

#[test]
fn interval_is_never_below_the_minimum() {
    let recorder = ServerMetricRecorder::new();
    let svc = OrcaService::new(&recorder).min_report_interval(Duration::from_secs(2));
    assert_eq!(svc.interval(None), Duration::from_secs(2));
    let secs = |s: u64| Some(Duration::from_secs(s).try_into().unwrap());
    assert_eq!(svc.interval(secs(1)), Duration::from_secs(2));
    assert_eq!(svc.interval(secs(9)), Duration::from_secs(9));
    let negative = prost_types::Duration {
        seconds: -5,
        nanos: 0,
    };
    assert_eq!(svc.interval(Some(negative)), Duration::from_secs(2));
    assert_eq!(
        OrcaService::new(&recorder).interval(None),
        DEFAULT_MIN_REPORT_INTERVAL
    );
    assert!(format!("{svc:?}").contains("2s"));
}

#[test]
fn reports_now_then_every_interval() {
    rt::test(|| async {
        let recorder = ServerMetricRecorder::new();
        recorder.set_cpu_utilization(0.5);
        let svc = OrcaService::new(&recorder).min_report_interval(Duration::from_millis(10));
        let mut stream = svc
            .stream_core_metrics(ask(Some(Duration::from_millis(100))))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(stream.interval(), Duration::from_millis(100));

        let start = rt::now();
        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(first.cpu_utilization, 0.5);
        assert!(rt::now() - start < Duration::from_millis(100));

        // Nothing before the interval is up, even after a change.
        recorder.set_cpu_utilization(0.75);
        assert!(stream.next().now_or_never().is_none());

        let second = stream.next().await.unwrap().unwrap();
        assert_eq!(second.cpu_utilization, 0.75);
        assert!(rt::now() - start >= Duration::from_millis(100));
    });
}

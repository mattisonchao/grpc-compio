use futures_util::{FutureExt, StreamExt};
use grpc_compio::{Code, Request, rt};

use super::*;

const ECHO: &str = "echo.Echo";

fn ask(service: &str) -> Request<HealthCheckRequest> {
    Request::new(HealthCheckRequest {
        service: service.to_owned(),
    })
}

async fn status_of(svc: &HealthService, service: &str) -> Result<Wire, Code> {
    match svc.check(ask(service)).await {
        Ok(resp) => Ok(Wire::try_from(resp.into_inner().status).unwrap()),
        Err(status) => Err(status.code()),
    }
}

async fn next_status(stream: &mut WatchStream) -> Wire {
    let item = stream.next().await.expect("watch stream ended");
    Wire::try_from(item.expect("watch failed").status).unwrap()
}

#[test]
fn check_follows_the_reporter() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        let svc = reporter.service();

        assert_eq!(status_of(&svc, "").await, Ok(Wire::Serving));
        assert_eq!(status_of(&svc, ECHO).await, Err(Code::NotFound));

        reporter.set_service_status(ECHO, ServingStatus::NotServing);
        assert_eq!(status_of(&svc, ECHO).await, Ok(Wire::NotServing));
        assert_eq!(
            reporter.service_status(ECHO),
            Some(ServingStatus::NotServing)
        );

        reporter.set_service_status(ECHO, ServingStatus::Unknown);
        assert_eq!(status_of(&svc, ECHO).await, Ok(Wire::Unknown));

        reporter.clear_service_status(ECHO);
        assert_eq!(status_of(&svc, ECHO).await, Err(Code::NotFound));
        assert_eq!(reporter.service_status(ECHO), None);
    });
}

#[test]
fn shutdown_freezes_everything_as_not_serving() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        let svc = reporter.service();
        reporter.set_service_status(ECHO, ServingStatus::Serving);

        reporter.shutdown();
        assert_eq!(status_of(&svc, "").await, Ok(Wire::NotServing));
        assert_eq!(status_of(&svc, ECHO).await, Ok(Wire::NotServing));

        // Ignored while shut down.
        reporter.set_service_status(ECHO, ServingStatus::Serving);
        reporter.set_service_status("late.Service", ServingStatus::Serving);
        assert_eq!(status_of(&svc, ECHO).await, Ok(Wire::NotServing));
        assert_eq!(status_of(&svc, "late.Service").await, Err(Code::NotFound));

        reporter.resume();
        assert_eq!(status_of(&svc, ECHO).await, Ok(Wire::Serving));
        reporter.set_service_status(ECHO, ServingStatus::NotServing);
        assert_eq!(status_of(&svc, ECHO).await, Ok(Wire::NotServing));
    });
}

#[test]
fn list_has_a_limit() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        let svc = reporter.service();
        // With the overall entry this makes exactly LIST_LIMIT.
        for i in 1..LIST_LIMIT {
            reporter.set_service_status(format!("svc{i}"), ServingStatus::Serving);
        }
        let listed = svc.list(Request::new(HealthListRequest {})).await.unwrap();
        assert_eq!(listed.into_inner().statuses.len(), LIST_LIMIT);

        reporter.set_service_status("one.TooMany", ServingStatus::Unknown);
        let err = svc
            .list(Request::new(HealthListRequest {}))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
    });
}

#[test]
fn watch_reports_only_real_changes() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        let svc = reporter.service();
        let mut stream = svc.watch(ask(ECHO)).await.unwrap().into_inner();

        assert_eq!(next_status(&mut stream).await, Wire::ServiceUnknown);

        reporter.set_service_status(ECHO, ServingStatus::Serving);
        assert_eq!(next_status(&mut stream).await, Wire::Serving);

        // Setting the same status again sends nothing.
        reporter.set_service_status(ECHO, ServingStatus::Serving);
        assert!(stream.next().now_or_never().is_none());

        // A change to another service sends nothing either.
        reporter.set_service_status("other.Service", ServingStatus::NotServing);
        assert!(stream.next().now_or_never().is_none());

        reporter.shutdown();
        assert_eq!(next_status(&mut stream).await, Wire::NotServing);

        reporter.resume();
        reporter.clear_service_status(ECHO);
        assert_eq!(next_status(&mut stream).await, Wire::ServiceUnknown);
    });
}

#[test]
fn dropped_watch_unparks() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        let svc = reporter.service();
        let mut stream = svc.watch(ask("")).await.unwrap().into_inner();
        assert_eq!(next_status(&mut stream).await, Wire::Serving);
        assert!(stream.next().now_or_never().is_none());
        assert_eq!(svc.local.parked.borrow().len(), 1);
        drop(stream);
        assert!(svc.local.parked.borrow().is_empty());
    });
}

/// The server ends a `Watch` stream `CANCELLED` once its shutdown starts.
#[test]
fn watch_ends_cancelled_on_shutdown() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        let response = reporter.service().watch(ask("")).await.unwrap();
        let EndOnShutdown(status) = response
            .extensions()
            .get::<EndOnShutdown>()
            .expect("a Watch response ends on shutdown");
        assert_eq!(status.code(), Code::Cancelled);
        assert_eq!(status.message(), SHUTTING_DOWN);
    });
}

#[test]
fn debug_lists_statuses() {
    let reporter = HealthReporter::new();
    reporter.set_service_status(ECHO, ServingStatus::NotServing);
    let text = format!("{reporter:?}");
    assert!(text.contains(r#""echo.Echo": NotServing"#), "{text}");
    assert_eq!(ServingStatus::NotServing.to_string(), "NotServing");
}

/// Records the thread that woke it.
#[derive(Default)]
struct WokenOn(Mutex<Option<std::thread::ThreadId>>);

impl std::task::Wake for WokenOn {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        *self.0.lock().expect("not poisoned") = Some(std::thread::current().id());
    }
}

// A slot's pump waits for the reporter, which may be used from any thread:
// a status set there wakes the pump from that thread. Through the wake
// gate, the pump is woken from its own slot's thread, never through
// compio's bounded queue from the other.
#[test]
fn a_reporter_on_another_thread_wakes_the_pump_through_the_gate() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        let woken_on = Arc::new(WokenOn::default());
        let waker = Waker::from(woken_on.clone());
        let (mut since, mut remote) = (0, None);
        assert!(
            reporter
                .registry
                .poll_moved(&mut since, &mut remote, &mut Context::from_waker(&waker))
                .is_pending()
        );
        let other = reporter.clone();
        std::thread::spawn(move || other.set_service_status("svc", ServingStatus::NotServing))
            .join()
            .expect("the reporter's thread ran");
        let mut woken = None;
        for _ in 0..10_000 {
            woken = *woken_on.0.lock().expect("not poisoned");
            if woken.is_some() {
                break;
            }
            rt::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert_eq!(
            woken,
            Some(std::thread::current().id()),
            "woken from the reporter's thread, through compio's queue",
        );
    });
}

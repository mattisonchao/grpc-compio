use std::cell::RefCell;
use std::time::{Duration, Instant};

use super::*;
use crate::Code;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

#[test]
fn service_config_selects_the_method_config() {
    let config = ServiceConfig::parse(
        r#"{"methodConfig": [
            {"name": [{"service": "a.Svc", "method": "Get"}], "timeout": "1.5s",
             "waitForReady": true, "maxRequestMessageBytes": 1024,
             "maxResponseMessageBytes": 2048,
             "retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.1s",
                 "maxBackoff": "1s", "backoffMultiplier": 2,
                 "retryableStatusCodes": ["UNAVAILABLE"]}},
            {"name": [{"service": "b.Svc"}],
             "hedgingPolicy": {"maxAttempts": 2, "hedgingDelay": "0.5s"}}
        ]}"#,
    )
    .unwrap();
    let md = MetadataMap::new();

    let get = config.select("/a.Svc/Get", &md).unwrap();
    assert_eq!(get.timeout, Some(ms(1500)));
    assert_eq!(get.wait_for_ready, Some(true));
    assert_eq!(get.max_request_message_bytes, Some(1024));
    assert_eq!(get.max_response_message_bytes, Some(2048));
    assert_eq!(get.retry_policy.as_ref().map(|p| p.max_attempts()), Some(3));
    assert!(get.hedging_policy.is_none());
    assert!(get.filters.is_empty() && get.pick_attributes.is_empty());
    assert_eq!(get.request_hash, None);

    let hedged = config.select("/b.Svc/Any", &md).unwrap();
    assert_eq!(
        hedged.hedging_policy.map(|p| p.hedging_delay()),
        Some(ms(500))
    );
    assert!(hedged.retry_policy.is_none());

    // No method config: the defaults.
    let other = config.select("/c.Svc/X", &md).unwrap();
    assert!(other.timeout.is_none() && other.retry_policy.is_none());
    assert!(format!("{other:?}").contains("filters: 0"));
}

#[test]
fn the_earlier_deadline_wins() {
    let now = Instant::now();
    let mut config = CallConfig::default();
    assert_eq!(config.deadline(now, None), None);
    assert_eq!(config.deadline(now, Some(now + ms(5))), Some(now + ms(5)));
    config.timeout = Some(ms(100));
    assert_eq!(config.deadline(now, None), Some(now + ms(100)));
    assert_eq!(config.deadline(now, Some(now + ms(50))), Some(now + ms(50)));
    assert_eq!(
        config.deadline(now, Some(now + ms(500))),
        Some(now + ms(100))
    );
}

#[test]
fn pick_attributes_hold_one_value_per_type() {
    let mut attrs = PickAttributes::new();
    assert!(attrs.is_empty());
    attrs.insert(7u32);
    attrs.insert("host");
    attrs.insert(8u32);
    assert_eq!(attrs.get::<u32>(), Some(&8));
    assert_eq!(attrs.get::<&str>(), Some(&"host"));
    assert_eq!(attrs.get::<u64>(), None);
    let copy = attrs.clone();
    assert!(attrs.remove::<u32>());
    assert!(!attrs.remove::<u32>());
    assert_eq!(copy.get::<u32>(), Some(&8), "clones keep their values");
}

/// Records what each filter saw, in order.
type Log = Rc<RefCell<Vec<String>>>;

struct Recording {
    name: &'static str,
    start: FilterStart,
    log: Log,
}

struct RecordingCall {
    name: &'static str,
    start: FilterStart,
    log: Log,
}

impl ClientCallFilter for Recording {
    fn new_call(&self, method_path: &str) -> Box<dyn CallFilter> {
        self.log
            .borrow_mut()
            .push(format!("{} new {method_path}", self.name));
        Box::new(RecordingCall {
            name: self.name,
            start: self.start.clone(),
            log: self.log.clone(),
        })
    }
}

impl CallFilter for RecordingCall {
    fn start(&mut self, request: &mut FilterRequest<'_>) -> FilterStart {
        self.log.borrow_mut().push(format!("{} start", self.name));
        request
            .metadata
            .insert("x-filter", self.name.parse().unwrap());
        request.pick_attributes.insert(self.name);
        self.start.clone()
    }
}

fn filter(name: &'static str, start: FilterStart, log: &Log) -> Rc<dyn ClientCallFilter> {
    Rc::new(Recording {
        name,
        start,
        log: log.clone(),
    })
}

#[test]
fn filters_start_in_order_and_their_delays_add_up() {
    let log = Log::default();
    let filters = [
        filter("a", FilterStart::proceed().after(ms(10)), &log),
        filter("b", FilterStart::proceed(), &log),
        filter("c", FilterStart::proceed().after(ms(5)), &log),
    ];
    let mut md = MetadataMap::new();
    let mut attrs = PickAttributes::new();
    let mut request = FilterRequest::new("/a.Svc/Get", &mut md, &mut attrs);
    let (calls, start) = start_filters(&filters, &mut request);
    assert_eq!(calls.len(), 3);
    assert_eq!(start.delay(), ms(15));
    assert!(start.outcome().is_ok());
    assert_eq!(
        *log.borrow(),
        [
            "a new /a.Svc/Get",
            "a start",
            "b new /a.Svc/Get",
            "b start",
            "c new /a.Svc/Get",
            "c start"
        ]
    );
    // The last filter's edits are what's left.
    assert_eq!(md.get("x-filter").unwrap(), "c");
    assert_eq!(attrs.get::<&str>(), Some(&"c"));
}

#[test]
fn a_failing_filter_stops_the_rest() {
    let log = Log::default();
    let filters = [
        filter("delay", FilterStart::proceed().after(ms(20)), &log),
        filter(
            "abort",
            FilterStart::fail(Status::unavailable("injected")).after(ms(1)),
            &log,
        ),
        filter("never", FilterStart::proceed(), &log),
    ];
    let mut md = MetadataMap::new();
    let mut attrs = PickAttributes::new();
    let (calls, start) = start_filters(
        &filters,
        &mut FilterRequest::new("/a.Svc/Get", &mut md, &mut attrs),
    );
    assert_eq!(calls.len(), 2);
    assert_eq!(start.delay(), ms(21), "the delay still applies first");
    let status = start.into_outcome().unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert!(!log.borrow().iter().any(|l| l.starts_with("never")));
}

#[test]
fn hooks_default_to_doing_nothing() {
    let log = Log::default();
    let mut call = filter("a", FilterStart::proceed(), &log).new_call("/a.Svc/Get");
    let mut md = MetadataMap::new();
    assert!(call.on_request_headers(&mut md).is_ok());
    assert!(call.on_response_headers(&mut md).is_ok());
    call.on_end(&Status::ok(""));
    assert!(md.is_empty());
}

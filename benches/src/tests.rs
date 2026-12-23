use super::*;

fn parse(args: &[&str]) -> Result<Options, String> {
    Options::parse(args.iter().map(|s| s.to_string()))
}

#[test]
fn parses_options() {
    let o = parse(&[
        "--rpc",
        "ping-pong",
        "--size",
        "1024",
        "--concurrency",
        "16",
        "--threads",
        "3",
        "--duration",
        "0.5",
    ])
    .unwrap();
    assert_eq!(o.rpc, Rpc::PingPong);
    assert_eq!((o.size, o.concurrency, o.threads), (1024, 16, 3));
    assert_eq!(o.duration, Duration::from_millis(500));
    assert!(parse(&["--rpc", "bidi"]).is_err());
    assert!(parse(&["--size"]).is_err());
    assert!(parse(&["--concurrency", "0"]).is_err());
    assert!(parse(&["--connections", "0"]).is_err());
    assert!(parse(&["--bogus", "1"]).is_err());
    assert_eq!(
        (o.transport, o.routing, o.connections),
        (Transport::H2, Routing::None, 1)
    );
    assert_eq!(o.workload(), "ping-pong");
}

#[test]
fn parses_transport_and_routing() {
    let o = parse(&[
        "--transport",
        "h3",
        "--routing",
        "steer",
        "--connections",
        "4",
        "--tls-dir",
        "/x",
    ])
    .unwrap();
    assert_eq!(
        (o.transport, o.routing, o.connections),
        (Transport::H3, Routing::Steer, 4)
    );
    assert_eq!(o.cert_path(), PathBuf::from("/x/cert.pem"));
    assert_eq!(o.workload(), "unary/h3/steer");
    assert!(o.h2_without_routing("tonic").is_err());
    assert!(parse(&[]).unwrap().h2_without_routing("tonic").is_ok());
    assert_eq!(
        parse(&["--routing", "hop"]).unwrap().workload(),
        "unary/hop"
    );
    assert_eq!(
        parse(&["--routing", "none"]).unwrap().routing,
        Routing::None
    );
    assert_eq!(
        parse(&["--transport", "h2"]).unwrap().transport,
        Transport::H2
    );
    assert!(parse(&["--transport", "h1"]).is_err());
    assert!(parse(&["--routing", "x"]).is_err());
    for s in ["unary", "server-stream", "ping-pong"] {
        assert_eq!(s.parse::<Rpc>().unwrap().to_string(), s);
    }
}

#[test]
fn routes_by_the_key_header() {
    use grpc_compio::metadata::MetadataMap;
    use grpc_compio::routing::{Lookup, Placement, Route, RouteKey};
    let mut metadata = MetadataMap::new();
    assert!(matches!(route_of_key(&metadata), Route::Here));
    metadata.insert(KEY_HEADER, "7".parse().unwrap());
    assert!(matches!(route_of_key(&metadata), Route::Key(k) if k.get() == 7));
    metadata.insert(KEY_HEADER, "x".parse().unwrap());
    assert!(matches!(route_of_key(&metadata), Route::Here));
    match ModuloPlacement(3).lookup(RouteKey::from(7)) {
        Lookup::Slot(slot) => assert_eq!(slot.get(), 1),
        _ => panic!("modulo placement always names a slot"),
    }
}

#[test]
fn spreads_workers_over_slots() {
    let o = parse(&["--threads", "3", "--concurrency", "16"]).unwrap();
    assert_eq!(o.client_threads(), 3);
    let workers: Vec<_> = (0..3).map(|c| o.workers_on(c)).collect();
    assert_eq!(workers, [6, 5, 5]);
    let firsts: Vec<_> = (0..3).map(|c| o.first_worker_on(c)).collect();
    assert_eq!(firsts, [0, 6, 11]);
    let o = parse(&["--threads", "8", "--concurrency", "1"]).unwrap();
    assert_eq!(o.client_threads(), 1);
    assert_eq!(o.workers_on(0), 1);
}

#[test]
fn records_only_inside_the_window() {
    let now = Instant::now();
    let mut r = Recorder::default();
    let past = Window {
        start: now - Duration::from_secs(2),
        end: now - Duration::from_secs(1),
    };
    r.record(&past, now);
    r.error(&past);
    assert_eq!((r.histogram.len(), r.errors), (0, 0));
    let open = Window {
        start: now,
        end: now + Duration::from_secs(60),
    };
    r.record(&open, now);
    r.error(&open);
    assert_eq!((r.histogram.len(), r.errors), (1, 1));
}

#[test]
fn finds_the_key_in_a_payload() {
    // Field 1, a 10-byte body whose first 8 bytes are key 7.
    let mut message = vec![0x0a, 10];
    message.extend_from_slice(&7u64.to_le_bytes());
    message.extend_from_slice(&[0, 0]);
    assert_eq!(key_in_payload(&message), Some(7));
    // A body too short, a message of another shape.
    assert_eq!(key_in_payload(&[0x0a, 2, 1, 2]), None);
    assert_eq!(key_in_payload(&[0x12, 0]), None);
    assert_eq!(key_in_payload(&[]), None);
    assert_eq!(
        parse(&["--routing", "message"]).unwrap().routing,
        Routing::Message
    );
    assert_eq!(Routing::Message.to_string(), "message");
    assert_eq!(
        parse(&["--routing", "forward"]).unwrap().routing,
        Routing::Forward
    );
    assert_eq!(Routing::Forward.to_string(), "forward");
}

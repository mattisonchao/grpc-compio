//! Message events, retry and hedging attempt spans, and the trace propagator, once per attempt.

use super::*;

/// A72's message events: on the client's attempt span and the server's
/// call span, numbered each way from 0, with each message's size.
#[test]
fn message_events() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = client(server.addr);
            let input = futures_util::stream::iter((1..=10).map(num));
            c.client_streaming(Request::new(input), "/test.Traced/Sum", Codec::default())
                .await
                .unwrap();
            let (server_id, client_id) = both_sides(
                &cap,
                "test.Traced/Sum",
                "client_streaming",
                Code::Ok,
                server.addr,
            )
            .await;
            let attempt = cap.attempts(client_id)[0].0;
            // Each request (1..=10) and the reply (55) is two bytes.
            let ten: Vec<_> = (0..10).map(|i| (i.to_string(), "2".to_owned())).collect();
            let one = vec![("0".to_owned(), "2".to_owned())];
            assert_eq!(cap.messages("Outbound message", attempt), ten);
            assert_eq!(cap.messages("Inbound message", attempt), one);
            assert_eq!(cap.messages("Inbound message", server_id), ten);
            assert_eq!(cap.messages("Outbound message", server_id), one);
            // None go to the call's own span.
            assert!(cap.messages("Outbound message", client_id).is_empty());
            c.inner().close();
            server.shutdown().await;
        }
    });
}

/// A channel to `addr` whose service config gives `test.Traced` `policy`.
fn with_policy(addr: SocketAddr, policy: &str) -> Client<Channel> {
    let config =
        format!(r#"{{"methodConfig": [{{"name": [{{"service": "test.Traced"}}], {policy}}}]}}"#)
            .parse::<ServiceConfig>()
            .unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .service_config(config);
    Client::new(Channel::from_endpoint(endpoint))
}

/// A retried call has a span for each attempt, and records the time it
/// waited between them.
#[test]
fn retry_attempt_spans() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = with_policy(
                server.addr,
                r#""retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.05s",
                    "maxBackoff": "0.2s", "backoffMultiplier": 2,
                    "retryableStatusCodes": ["UNAVAILABLE"]}"#,
            );
            c.unary(Request::new(num(3)), "/test.Traced/Flaky", Codec::default())
                .await
                .unwrap();
            let (client_id, call) = cap.call("grpc.client", "test.Traced/Flaky").await;
            assert_eq!(field(&call, "grpc.code"), "Ok");
            check_status(&call, Code::Ok);
            assert!(field(&call, "retry_delay_us").parse::<u64>().unwrap() > 0);
            let attempts = cap.attempts(client_id);
            assert_eq!(attempts.len(), 2, "{attempts:?}");
            let (first, second) = (&attempts[0].1, &attempts[1].1);
            assert_eq!(field(first, "previous-rpc-attempts"), "0");
            assert_eq!(field(first, "grpc.code"), "Unavailable");
            check_status(first, Code::Unavailable);
            assert_eq!(field(first, "otel.status_description"), "try again");
            assert_eq!(field(second, "previous-rpc-attempts"), "1");
            assert_eq!(field(second, "transparent-retry"), "false");
            assert_eq!(field(second, "grpc.code"), "Ok");
            assert_eq!(field(second, "peer"), server.addr.to_string());
            check_status(second, Code::Ok);
            for (_, attempt) in &attempts {
                assert!(attempt.closed, "{attempt:?}");
            }
            // The reply came on the second attempt.
            assert_eq!(cap.messages("Inbound message", attempts[1].0).len(), 1);
            assert!(cap.messages("Inbound message", attempts[0].0).is_empty());
            // Both sent the request.
            for (id, _) in &attempts {
                assert_eq!(cap.messages("Outbound message", *id).len(), 1);
            }
            c.inner().close();
            server.shutdown().await;
        }
    });
}

/// A hedged call has a span for each attempt; the one that lost ends
/// CANCELLED.
#[test]
fn hedged_attempt_spans() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = with_policy(
                server.addr,
                r#""hedgingPolicy": {"maxAttempts": 2, "hedgingDelay": "0.05s",
                    "nonFatalStatusCodes": ["UNAVAILABLE"]}"#,
            );
            c.unary(
                Request::new(num(3)),
                "/test.Traced/Hedged",
                Codec::default(),
            )
            .await
            .unwrap();
            let (client_id, call) = cap.call("grpc.client", "test.Traced/Hedged").await;
            check_status(&call, Code::Ok);
            let attempts = cap.attempts(client_id);
            assert_eq!(attempts.len(), 2, "{attempts:?}");
            let (first, second) = (&attempts[0].1, &attempts[1].1);
            assert_eq!(field(first, "previous-rpc-attempts"), "0");
            assert_eq!(field(first, "grpc.code"), "Cancelled");
            assert_eq!(field(second, "previous-rpc-attempts"), "1");
            assert_eq!(field(second, "grpc.code"), "Ok");
            // Each attempt sent the request; the reply came on the second.
            for (id, _) in &attempts {
                assert_eq!(cap.messages("Outbound message", *id).len(), 1);
            }
            assert_eq!(cap.messages("Inbound message", attempts[1].0).len(), 1);
            c.inner().close();
            server.shutdown().await;
        }
    });
}

/// What [`Recorder`] saw: each attempt's span and the header it wrote, and
/// each server call's span and the header it read.
#[derive(Default)]
struct Propagated {
    injected: Vec<(u64, String)>,
    extracted: Vec<(u64, Option<String>)>,
}

/// A propagator that writes `test-trace: attempt-N` (N counting its
/// injections; not the span ID, whose digits would change the header's
/// encoded size from run to run), and
/// records each attempt span and what the server read into which span.
#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Propagated>>);

fn span_id(span: &tracing::Span) -> u64 {
    span.id().map_or(0, |id| id.into_u64())
}

impl TracePropagator for Recorder {
    fn inject(&self, attempt: &tracing::Span, metadata: &mut MetadataMap) {
        let mut seen = self.0.lock().unwrap();
        let value = format!("attempt-{}", seen.injected.len());
        metadata.insert("test-trace", value.parse().unwrap());
        seen.injected.push((span_id(attempt), value));
    }

    fn extract(&self, metadata: &MetadataMap, call: &tracing::Span) {
        let header = metadata
            .get("test-trace")
            .map(|v| v.to_str().unwrap().to_owned());
        self.0
            .lock()
            .unwrap()
            .extracted
            .push((span_id(call), header));
    }
}

/// A trace propagator writes each attempt's context, retries included,
/// from inside the attempt's span, and the server reads it into its call's
/// span before the handler runs.
#[test]
fn propagator_runs_per_attempt() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let recorder = Recorder::default();
            let server = start(Svc, Server::builder().trace_propagator(recorder.clone())).await;
            let config = r#"{"methodConfig": [{"name": [{"service": "test.Traced"}],
                "retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.01s",
                "maxBackoff": "0.1s", "backoffMultiplier": 2,
                "retryableStatusCodes": ["UNAVAILABLE"]}}]}"#
                .parse::<ServiceConfig>()
                .unwrap();
            let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
                .unwrap()
                .service_config(config)
                .trace_propagator(recorder.clone());
            let c = Client::new(Channel::from_endpoint(endpoint));
            c.unary(Request::new(num(1)), "/test.Traced/Flaky", Codec::default())
                .await
                .unwrap();
            let (client_id, _) = cap.call("grpc.client", "test.Traced/Flaky").await;
            let attempts: Vec<u64> = cap.attempts(client_id).iter().map(|(id, _)| *id).collect();
            assert_eq!(attempts.len(), 2);
            let servers: Vec<u64> = cap.spans("grpc.server").iter().map(|(id, _)| *id).collect();
            let seen = std::mem::take(&mut *recorder.0.lock().unwrap());
            // One injection per attempt, each in its own span.
            let injected: Vec<u64> = seen.injected.iter().map(|(id, _)| *id).collect();
            assert_eq!(injected, attempts);
            // Each server call read its attempt's header, into its own span.
            let extracted: Vec<_> = seen.extracted.iter().map(|(id, _)| *id).collect();
            assert_eq!(extracted, servers);
            let headers: Vec<_> = seen.extracted.iter().map(|(_, h)| h.clone()).collect();
            let sent: Vec<_> = seen.injected.iter().map(|(_, h)| Some(h.clone())).collect();
            assert_eq!(headers, sent);
            c.inner().close();
            server.shutdown().await;
        }
    });
}

//! The service plumbing on its own: interceptor chains and their `Debug`, an
//! interceptor that panics before its future exists, panic payloads, observer
//! defaults, and a server's observer with channelz alone.

use std::future::Future;

use super::*;
#[cfg(feature = "client")]
use crate::Code;
use crate::{Status, rt};

/// A subscriber that wants every event, so the fields of `error!` are built.
pub(super) struct Everything;

impl tracing::Subscriber for Everything {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// A panic payload that is neither `&str` nor `String` has no message.
#[test]
fn a_panic_payload_without_text() {
    assert_eq!(panic_message(&5u8), "(not a string)");
    assert_eq!(panic_message(&"boom"), "boom");
}

/// The kind of a method follows from which side streams.
#[test]
fn call_types_follow_the_streaming_sides() {
    assert_eq!(CallType::new(false, false), CallType::Unary);
    assert_eq!(CallType::new(true, false), CallType::ClientStreaming);
    assert_eq!(CallType::new(false, true), CallType::ServerStreaming);
    assert_eq!(CallType::new(true, true), CallType::BidiStreaming);
}

/// An observer and a span that override nothing optional.
struct Plain;

impl CallObserver for Plain {
    type Span = Plain;

    fn on_start(&self, _: &CallInfo<'_>) -> Plain {
        Plain
    }
}

impl CallSpan for Plain {
    fn on_end(self, _: &Status, _: std::time::Duration) {}
}

/// The optional observer and span methods do nothing by default.
#[test]
fn observer_and_span_defaults_do_nothing() {
    Plain.on_overload(OverloadEvent::ConnectionRefused { peer: None });
    Plain.on_locality("us-east");
    Plain.on_transparent_retry();
}

/// An intercepted service shows what it wraps; its clones share what wraps
/// it.
#[test]
fn an_intercepted_service_shows_its_inner_service() {
    let intercepted = InterceptedService::new("svc", 7u8);
    assert_eq!(*intercepted.inner(), "svc");
    assert_eq!(*intercepted.interceptor(), 7);
    assert_eq!(
        format!("{intercepted:?}"),
        "InterceptedService { inner: \"svc\", .. }"
    );
    let clone = intercepted.clone();
    assert!(std::ptr::eq(clone.interceptor(), intercepted.interceptor()));
}

#[cfg(feature = "client")]
mod client {
    use std::pin::Pin;
    use std::rc::Rc;

    use super::super::client_interceptor::DynClientInterceptor;
    use super::*;
    use crate::Request;
    use crate::client::ClientStream;

    /// Fails every call it opens `Unavailable`.
    struct Refusing;

    impl CallTarget for Refusing {
        fn open<'a>(
            &'a self,
            _: &'a str,
            _: Request<()>,
            _: usize,
        ) -> Pin<Box<dyn Future<Output = Result<ClientStream, Status>> + 'a>> {
            Box::pin(async { Err(Status::unavailable("refused")) })
        }
    }

    /// Panics while making its future, before any of it runs.
    struct PanicsAtOnce(bool);

    impl ClientInterceptor for PanicsAtOnce {
        fn call<'a>(
            &'a self,
            path: &'a str,
            request: Request<()>,
            next: ClientNext<'a>,
        ) -> impl Future<Output = Result<ClientStream, Status>> + 'a {
            if self.0 {
                panic!("the interceptor panicked at once");
            }
            next.run(path, request)
        }
    }

    /// The interceptors count themselves in `Debug`.
    #[test]
    fn client_interceptors_debug_counts() {
        let mut interceptors = ClientInterceptors::default();
        assert_eq!(format!("{interceptors:?}"), "0");
        interceptors.push(PanicsAtOnce(false));
        assert_eq!(format!("{interceptors:?}"), "1");
    }

    /// An interceptor that panics before its future exists fails the call
    /// `Unknown`, and the panic is logged.
    #[test]
    fn an_interceptor_panicking_at_once_fails_the_call() {
        rt::test(|| async {
            let interceptors: Vec<Rc<dyn DynClientInterceptor>> =
                vec![Rc::new(PanicsAtOnce(false)), Rc::new(PanicsAtOnce(true))];
            let next = ClientNext::new(&interceptors, &Refusing, 1024);
            assert_eq!(
                format!("{next:?}"),
                "ClientNext { interceptors: 2, max_response_size: 1024, .. }"
            );
            crate::test_support::keep_a_second_dispatcher();
            let _log = tracing::subscriber::set_default(Everything);
            let err = next
                .run("/pkg.Svc/Get", Request::new(()))
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unknown);
            assert_eq!(err.message(), HANDLER_PANICKED);
        });
    }
}

#[cfg(feature = "server")]
mod server {
    use std::pin::Pin;

    use super::*;
    use crate::channelz::Channelz;
    use crate::server::{Call, DynService};

    /// Answers every call OK.
    struct Answers;

    impl DynService for Answers {
        fn call<'a>(&'a self, _: Call) -> Pin<Box<dyn Future<Output = Status> + 'a>> {
            Box::pin(async { Status::ok("") })
        }

        fn call_type(&self, _: &str) -> Option<CallType> {
            None
        }

        #[cfg(feature = "http3")]
        fn is_idempotent(&self, _: &str) -> bool {
            false
        }

        fn request_settings(&self) -> crate::server::RequestSettings {
            crate::server::RequestSettings::default()
        }

        fn is_shielded(&self) -> bool {
            false
        }
    }

    /// Passes every call on.
    struct Pass;

    impl Interceptor for Pass {
        async fn call(&self, call: Call, next: Next<'_>) -> Status {
            next.run(call).await
        }
    }

    /// The interceptors and the rest of a call's way count their interceptors
    /// in `Debug`.
    #[test]
    fn server_interceptors_debug_counts() {
        let mut interceptors = ServerInterceptors::default();
        assert_eq!(format!("{interceptors:?}"), "0");
        interceptors.push(Pass);
        assert_eq!(format!("{interceptors:?}"), "1");
        let next = Next::new(interceptors.get().unwrap(), &Answers);
        assert_eq!(format!("{next:?}"), "Next { interceptors: 1, .. }");
    }

    /// The head of a call to `/pkg.Svc/Get`.
    fn head() -> http::request::Parts {
        http::Request::builder()
            .uri("/pkg.Svc/Get")
            .body(())
            .unwrap()
            .into_parts()
            .0
    }

    /// An observer with channelz alone follows a call without spans: its
    /// messages, its end, a cancelled end, and a call dropped unended.
    #[test]
    fn channelz_alone_follows_calls_without_spans() {
        rt::test(|| async {
            let channelz = Channelz::new();
            let mut observer = Observer::default();
            observer.set_channelz(&channelz);
            observer.serve(None);
            assert_eq!(
                format!("{observer:?}"),
                "Observer { user: 0, channelz: true }"
            );
            let socket = observer.open_socket(None, None);

            let call = observer
                .start(
                    &mut head(),
                    None,
                    None,
                    socket.as_ref().map(|socket| socket.counters_rc()),
                )
                .unwrap();
            call.received(b"hi", 7);
            call.request_end();
            call.sent(Some(b"hi"), 7);
            call.end(&Status::ok(""));

            let call = observer.start(&mut head(), None, None, None).unwrap();
            call.end_cancelled(&Status::cancelled("gone"));

            let call = observer.start(&mut head(), None, None, None).unwrap();
            drop(call);

            let servers = channelz.servers(0, 0).await;
            let calls = &servers.items[0].calls;
            assert_eq!((calls.started, calls.succeeded, calls.failed), (3, 1, 2));
        });
    }

    /// A user observer sees a response sent without its plain bytes.
    #[test]
    fn a_span_sees_a_message_sent_without_its_bytes() {
        rt::test(|| async {
            let mut observer = Observer::default();
            observer.add(Plain);
            let call = observer.start(&mut head(), None, None, None).unwrap();
            call.sent(None, 7);
            call.end(&Status::ok(""));
        });
    }
}

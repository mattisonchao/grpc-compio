use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::{Buf, Bytes};
use http::{HeaderMap, HeaderValue, Response, StatusCode};

use super::*;
use crate::Code;
use crate::routing::SlotId;
use crate::server::redirect::{Hinted, Primed};

/// What the fake stream saw, in order.
#[derive(Debug, PartialEq, Eq)]
enum Sent {
    Headers {
        status: StatusCode,
        content_type: Option<String>,
        grpc_status: Option<String>,
        end: bool,
    },
    /// The head before it had this `content-length`.
    Length(String),
    Data(Bytes),
    Trailers(Option<String>),
    Finished,
    Released(usize),
    #[cfg_attr(not(compio_sim), allow(dead_code))]
    Reset(u32),
    /// A whole response, from a stream that takes one whole.
    Whole {
        status: StatusCode,
        owner: Option<String>,
        body: Bytes,
        head_only: bool,
    },
}

#[derive(Default)]
struct FakeState {
    request: VecDeque<Result<Bytes, StreamGone>>,
    sent: Vec<Sent>,
    /// Takes a whole response whole, as HTTP/1 does, instead of in parts.
    whole: bool,
}

#[derive(Clone, Default)]
struct Fake(Rc<RefCell<FakeState>>);

impl Fake {
    fn with_request(pieces: impl IntoIterator<Item = Result<Bytes, StreamGone>>) -> Self {
        let fake = Fake::default();
        fake.0.borrow_mut().request.extend(pieces);
        fake
    }

    /// A fake that takes a whole response whole.
    fn whole() -> Self {
        let fake = Fake::default();
        fake.0.borrow_mut().whole = true;
        fake
    }

    fn sent(&self) -> Vec<Sent> {
        std::mem::take(&mut self.0.borrow_mut().sent)
    }

    fn push(&self, sent: Sent) {
        self.0.borrow_mut().sent.push(sent);
    }
}

fn header(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .map(|value| value.to_str().unwrap().to_owned())
}

impl ServerStream for Fake {
    fn poll_data(&mut self, _cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        Poll::Ready(self.0.borrow_mut().request.pop_front())
    }

    fn release_capacity(&mut self, n: usize) {
        self.push(Sent::Released(n));
    }

    fn poll_reset(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Ready(())
    }

    fn send_headers(&mut self, head: Response<()>, end: bool) -> Result<(), StreamGone> {
        self.push(Sent::Headers {
            status: head.status(),
            content_type: header(head.headers(), "content-type"),
            grpc_status: header(head.headers(), "grpc-status"),
            end,
        });
        if let Some(length) = header(head.headers(), "content-length") {
            self.push(Sent::Length(length));
        }
        Ok(())
    }

    fn poll_capacity(
        &mut self,
        _cx: &mut Context<'_>,
        _len: usize,
    ) -> Poll<Result<(), StreamGone>> {
        Poll::Ready(Ok(()))
    }

    fn send_data(&mut self, mut chunk: Chunk) -> Result<(), StreamGone> {
        self.push(Sent::Data(chunk.copy_to_bytes(chunk.remaining())));
        Ok(())
    }

    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone> {
        self.push(Sent::Trailers(header(&trailers, "grpc-status")));
        Ok(())
    }

    fn finish_body(&mut self) -> Result<(), StreamGone> {
        self.push(Sent::Finished);
        Ok(())
    }

    fn send_response(
        &mut self,
        head: Response<()>,
        body: Bytes,
        head_only: bool,
    ) -> Result<(), StreamGone> {
        if !self.0.borrow().whole {
            return send_in_parts(self, head, body, head_only);
        }
        self.push(Sent::Whole {
            status: head.status(),
            owner: header(head.headers(), "compio-owner-slot"),
            body,
            head_only,
        });
        Ok(())
    }

    fn peer_header_limit(&self) -> Option<u32> {
        Some(7)
    }

    fn reset(&mut self, code: u32) {
        self.push(Sent::Reset(code));
    }
}

/// Upper-cases the request; wraps response data in brackets; puts the
/// status in a `T<code>` piece; fails a request piece `bad` and a request
/// that ends after `half`.
struct Shout;

impl BodyTranslator for Shout {
    fn request_data(&mut self, data: Bytes) -> Result<Bytes, Status> {
        match &data[..] {
            b"bad" => Err(Status::invalid_argument("bad piece")),
            b"half" | b"skip" => Ok(Bytes::new()),
            data => Ok(Bytes::from(data.to_ascii_uppercase())),
        }
    }

    fn request_end(&mut self) -> Result<(), Status> {
        Ok(())
    }

    fn response_head(&mut self, head: &mut http::response::Parts, end: bool) {
        let content_type = if end { "shout/end" } else { "shout" };
        head.headers
            .insert("content-type", HeaderValue::from_static(content_type));
    }

    fn response_data(&mut self, data: Bytes) -> Bytes {
        Bytes::from([b"[", &data[..], b"]"].concat())
    }

    fn response_trailers(&mut self, trailers: HeaderMap) -> Bytes {
        let code = header(&trailers, "grpc-status").unwrap_or_default();
        Bytes::from(format!("T{code}"))
    }
}

/// Fails at the end of the request.
struct Truncated;

impl BodyTranslator for Truncated {
    fn request_data(&mut self, data: Bytes) -> Result<Bytes, Status> {
        Ok(data)
    }

    fn request_end(&mut self) -> Result<(), Status> {
        Err(Status::internal("truncated"))
    }

    fn response_head(&mut self, _head: &mut http::response::Parts, _end: bool) {}

    fn response_data(&mut self, data: Bytes) -> Bytes {
        data
    }

    fn response_trailers(&mut self, _trailers: HeaderMap) -> Bytes {
        Bytes::new()
    }
}

/// Uses the provided `request_end`.
struct Identity;

impl BodyTranslator for Identity {
    fn request_data(&mut self, data: Bytes) -> Result<Bytes, Status> {
        Ok(data)
    }

    fn response_head(&mut self, _head: &mut http::response::Parts, _end: bool) {}

    fn response_data(&mut self, data: Bytes) -> Bytes {
        data
    }

    fn response_trailers(&mut self, _trailers: HeaderMap) -> Bytes {
        Bytes::new()
    }
}

/// Answers by path: `/respond` with a body, `/empty` without, `/translate`
/// with [`Shout`]; passes the rest.
struct ByPath;

impl HttpAdapter for ByPath {
    fn adapt(&self, head: &mut http::request::Parts) -> Adapt {
        match head.uri.path() {
            "/respond" => Adapt::Respond(Response::new(Bytes::from_static(b"hello"))),
            "/empty" => {
                let mut response = Response::new(Bytes::new());
                *response.status_mut() = StatusCode::NO_CONTENT;
                Adapt::Respond(response)
            }
            // A length that is wrong for the body, and a body a 304 can't have.
            "/not-modified" => {
                let mut response = Response::new(Bytes::from_static(b"stale"));
                *response.status_mut() = StatusCode::NOT_MODIFIED;
                response
                    .headers_mut()
                    .insert("content-length", HeaderValue::from_static("5"));
                Adapt::Respond(response)
            }
            // A `HEAD` answered with the length alone; the method changed.
            "/length" => {
                head.method = http::Method::GET;
                let mut response = Response::new(Bytes::new());
                response
                    .headers_mut()
                    .insert("content-length", HeaderValue::from_static("1234"));
                Adapt::Respond(response)
            }
            "/translate" => {
                head.method = http::Method::POST;
                Adapt::Translate(Box::new(Shout))
            }
            _ => Adapt::Pass,
        }
    }
}

fn head(path: &str) -> http::request::Parts {
    let (parts, ()) = http::Request::get(path).body(()).unwrap().into_parts();
    parts
}

fn adapted(path: &str, fake: &Fake) -> Option<AdaptedStream<Fake>> {
    let adapter = Adapter(Rc::new(ByPath));
    match adapt(Some(&adapter), &mut head(path), fake.clone()) {
        Adapted::Call(stream) => Some(stream),
        Adapted::Answered => None,
    }
}

fn poll<T>(f: impl FnOnce(&mut Context<'_>) -> Poll<T>) -> Poll<T> {
    let mut cx = Context::from_waker(Waker::noop());
    f(&mut cx)
}

fn grpc_head(end: bool) -> (Response<()>, bool) {
    let mut head = Response::new(());
    head.headers_mut()
        .insert("content-type", HeaderValue::from_static("application/grpc"));
    if end {
        head.headers_mut()
            .insert("grpc-status", HeaderValue::from_static("5"));
    }
    (head, end)
}

fn trailers(code: Code) -> HeaderMap {
    let mut trailers = HeaderMap::new();
    Status::new(code, "").add_header(&mut trailers).unwrap();
    trailers
}

#[test]
fn responds_with_and_without_a_body() {
    let fake = Fake::default();
    assert!(adapted("/respond", &fake).is_none());
    assert_eq!(
        fake.sent(),
        [
            Sent::Headers {
                status: StatusCode::OK,
                content_type: None,
                grpc_status: None,
                end: false
            },
            Sent::Length("5".to_owned()),
            Sent::Data(Bytes::from_static(b"hello")),
            Sent::Finished,
        ]
    );
    assert!(adapted("/empty", &fake).is_none());
    assert_eq!(
        fake.sent(),
        [Sent::Headers {
            status: StatusCode::NO_CONTENT,
            content_type: None,
            grpc_status: None,
            end: true
        }]
    );
}

/// A `HEAD` gets the head a `GET` would get, with its length, and no body.
#[test]
fn a_head_request_gets_the_head_alone() {
    let fake = Fake::default();
    let adapter = Adapter(Rc::new(ByPath));
    let mut request = head("/respond");
    request.method = http::Method::HEAD;
    assert!(matches!(
        adapt(Some(&adapter), &mut request, fake.clone()),
        Adapted::Answered
    ));
    let answer = |end| Sent::Headers {
        status: StatusCode::OK,
        content_type: None,
        grpc_status: None,
        end,
    };
    assert_eq!(fake.sent(), [answer(true), Sent::Length("5".to_owned())]);
    // An empty body keeps the length the adapter gave, even though it
    // made the request a `GET`.
    let mut request = head("/length");
    request.method = http::Method::HEAD;
    let _ = adapt(Some(&adapter), &mut request, fake.clone());
    assert_eq!(fake.sent(), [answer(true), Sent::Length("1234".to_owned())]);
}

/// 1xx, 204 and 304 responses have neither a body nor a length.
#[test]
fn some_statuses_have_no_body_and_no_length() {
    let fake = Fake::default();
    assert!(adapted("/not-modified", &fake).is_none());
    assert_eq!(
        fake.sent(),
        [Sent::Headers {
            status: StatusCode::NOT_MODIFIED,
            content_type: None,
            grpc_status: None,
            end: true
        }]
    );
    assert!(has_no_body(StatusCode::CONTINUE));
    assert!(has_no_body(StatusCode::NO_CONTENT));
    assert!(!has_no_body(StatusCode::OK));
    assert!(!has_no_body(StatusCode::NOT_FOUND));
}

#[test]
fn passes_everything_through_when_not_translated() {
    let fake = Fake::with_request([Ok(Bytes::from_static(b"abc"))]);
    // No adapter at all, and an adapter that passes.
    let Adapted::Call(none) = adapt(None, &mut head("/x"), fake.clone()) else {
        panic!("no adapter answers nothing");
    };
    assert!(!none.is_translated());
    let mut stream = adapted("/x", &fake).expect("passed");
    assert!(!stream.is_translated());
    assert_eq!(
        poll(|cx| stream.poll_data(cx)),
        Poll::Ready(Some(Ok(Bytes::from_static(b"abc"))))
    );
    assert_eq!(poll(|cx| stream.poll_data(cx)), Poll::Ready(None));
    stream.release_capacity(3);
    assert!(poll(|cx| stream.poll_reset(cx)).is_ready());
    assert_eq!(stream.peer_header_limit(), Some(7));
    let (head, end) = grpc_head(false);
    stream.send_headers(head, end).unwrap();
    assert!(matches!(
        poll(|cx| stream.poll_capacity(cx, 5)),
        Poll::Ready(Ok(()))
    ));
    stream
        .send_data(Chunk::raw(Bytes::from_static(b"m")))
        .unwrap();
    stream.send_trailers(trailers(Code::Ok)).unwrap();
    assert_eq!(
        fake.sent(),
        [
            Sent::Released(3),
            Sent::Headers {
                status: StatusCode::OK,
                content_type: Some("application/grpc".into()),
                grpc_status: None,
                end: false
            },
            Sent::Data(Bytes::from_static(b"m")),
            Sent::Trailers(Some("0".into())),
        ]
    );
    // Once ended, nothing more goes out.
    assert!(stream.send_data(Chunk::raw(Bytes::new())).is_err());
    assert!(stream.send_trailers(HeaderMap::new()).is_err());
    assert!(stream.send_headers(Response::new(()), true).is_err());
    assert!(matches!(
        poll(|cx| stream.poll_capacity(cx, 1)),
        Poll::Ready(Err(_))
    ));
    let mut other = adapted("/x", &fake).expect("passed");
    other.finish_body().unwrap();
    assert_eq!(fake.sent(), [Sent::Finished]);
}

#[test]
fn translates_both_bodies() {
    let fake = Fake::with_request([
        Ok(Bytes::from_static(b"skip")),
        Ok(Bytes::from_static(b"abc")),
    ]);
    let mut stream = adapted("/translate", &fake).expect("translated");
    assert!(stream.is_translated());
    // An empty translation reads on; the window goes back at once.
    assert_eq!(
        poll(|cx| stream.poll_data(cx)),
        Poll::Ready(Some(Ok(Bytes::from_static(b"ABC"))))
    );
    assert_eq!(poll(|cx| stream.poll_data(cx)), Poll::Ready(None));
    // Ended stays ended.
    assert_eq!(poll(|cx| stream.poll_data(cx)), Poll::Ready(None));
    // The caller's give-back is the adapter's business already.
    stream.release_capacity(3);
    let (head, end) = grpc_head(false);
    stream.send_headers(head, end).unwrap();
    stream
        .send_data(Chunk::raw(Bytes::from_static(b"m")))
        .unwrap();
    stream.send_trailers(trailers(Code::NotFound)).unwrap();
    assert_eq!(
        fake.sent(),
        [
            Sent::Released(4),
            Sent::Released(3),
            Sent::Headers {
                status: StatusCode::OK,
                content_type: Some("shout".into()),
                grpc_status: None,
                end: false
            },
            Sent::Data(Bytes::from_static(b"[m]")),
            Sent::Data(Bytes::from_static(b"T5")),
            Sent::Finished,
        ]
    );
}

#[test]
fn a_trailers_only_answer_is_translated_too() {
    let fake = Fake::default();
    let mut stream = adapted("/translate", &fake).expect("translated");
    let (head, end) = grpc_head(true);
    stream.send_headers(head, end).unwrap();
    assert_eq!(
        fake.sent(),
        [Sent::Headers {
            status: StatusCode::OK,
            content_type: Some("shout/end".into()),
            grpc_status: Some("5".into()),
            end: true
        }]
    );
    assert!(stream.send_trailers(HeaderMap::new()).is_err());
}

#[test]
fn a_bad_request_piece_ends_the_call_with_its_status() {
    // Before the response head: Trailers-Only, through the translator.
    let fake = Fake::with_request([Ok(Bytes::from_static(b"bad"))]);
    let mut stream = adapted("/translate", &fake).expect("translated");
    assert!(matches!(
        poll(|cx| stream.poll_data(cx)),
        Poll::Ready(Some(Err(_)))
    ));
    assert_eq!(
        fake.sent(),
        [
            Sent::Released(3),
            Sent::Headers {
                status: StatusCode::OK,
                content_type: Some("shout/end".into()),
                grpc_status: Some("3".into()),
                end: true
            },
        ]
    );
    let (head, end) = grpc_head(false);
    assert!(stream.send_headers(head, end).is_err());

    // After it: trailers, through the translator.
    let fake = Fake::with_request([Ok(Bytes::from_static(b"bad"))]);
    let mut stream = adapted("/translate", &fake).expect("translated");
    let (head, end) = grpc_head(false);
    stream.send_headers(head, end).unwrap();
    fake.sent();
    assert!(matches!(
        poll(|cx| stream.poll_data(cx)),
        Poll::Ready(Some(Err(_)))
    ));
    assert_eq!(
        fake.sent(),
        [
            Sent::Released(3),
            Sent::Data(Bytes::from_static(b"T3")),
            Sent::Finished,
        ]
    );

    // After the response ended, nothing more goes out.
    let fake = Fake::with_request([Ok(Bytes::from_static(b"bad"))]);
    let mut stream = adapted("/translate", &fake).expect("translated");
    let (head, end) = grpc_head(true);
    stream.send_headers(head, end).unwrap();
    fake.sent();
    assert!(matches!(
        poll(|cx| stream.poll_data(cx)),
        Poll::Ready(Some(Err(_)))
    ));
    assert_eq!(fake.sent(), [Sent::Released(3)]);
}

#[test]
fn a_request_that_ends_badly_fails_and_a_lost_client_is_lost() {
    let fake = Fake::with_request([Ok(Bytes::from_static(b"x"))]);
    let mut stream = AdaptedStream::translated(fake.clone(), Box::new(Truncated));
    assert_eq!(
        poll(|cx| stream.poll_data(cx)),
        Poll::Ready(Some(Ok(Bytes::from_static(b"x"))))
    );
    assert!(matches!(
        poll(|cx| stream.poll_data(cx)),
        Poll::Ready(Some(Err(_)))
    ));
    let sent = fake.sent();
    assert!(matches!(
        &sent[1],
        Sent::Headers { grpc_status: Some(code), end: true, .. } if code == "13"
    ));

    let fake = Fake::with_request([Err(StreamGone)]);
    let mut stream = AdaptedStream::translated(fake.clone(), Box::new(Identity));
    assert!(matches!(
        poll(|cx| stream.poll_data(cx)),
        Poll::Ready(Some(Err(_)))
    ));
    assert!(fake.sent().is_empty());

    // The provided request_end accepts the end.
    let fake = Fake::default();
    let mut stream = AdaptedStream::translated(fake.clone(), Box::new(Identity));
    assert_eq!(poll(|cx| stream.poll_data(cx)), Poll::Ready(None));
    stream.send_headers(Response::new(()), false).unwrap();
    stream
        .send_data(Chunk::raw(Bytes::from_static(b"d")))
        .unwrap();
    stream.send_trailers(HeaderMap::new()).unwrap();
    assert_eq!(fake.sent().len(), 4);
}

#[test]
fn debug_names_the_decision() {
    assert_eq!(format!("{:?}", Adapt::Pass), "Pass");
    assert_eq!(
        format!("{:?}", Adapt::Translate(Box::new(Identity))),
        "Translate"
    );
    let respond = format!("{:?}", Adapt::Respond(Response::new(Bytes::new())));
    assert!(respond.starts_with("Respond("), "{respond}");
    assert_eq!(format!("{:?}", Adapter(Rc::new(ByPath))), "HttpAdapter");
}

/// A reset reaches the transport with its code, translated or not, and
/// ends the response.
#[test]
fn a_reset_goes_through_with_its_code() {
    for path in ["/x", "/translate"] {
        let fake = Fake::default();
        let mut stream = adapted(path, &fake).expect("a call");
        stream.reset(0x2);
        assert_eq!(fake.sent(), [Sent::Reset(0x2)]);
        assert!(stream.send_trailers(HeaderMap::new()).is_err());
    }
}

/// A stream that frames a whole response better than in parts (HTTP/1, by
/// its length) gets it whole through every wrapper; a translated body still
/// goes out in parts, through the translator.
#[test]
fn wrappers_hand_a_whole_response_on() {
    fn send(stream: &mut dyn ServerStream) {
        let mut head = Response::new(());
        *head.status_mut() = StatusCode::NOT_FOUND;
        stream
            .send_response(head, Bytes::from_static(b"no"), false)
            .unwrap();
    }
    let whole = |owner: Option<&str>| {
        vec![Sent::Whole {
            status: StatusCode::NOT_FOUND,
            owner: owner.map(str::to_owned),
            body: Bytes::from_static(b"no"),
            head_only: false,
        }]
    };

    let fake = Fake::whole();
    let mut plain = adapted("/x", &fake).expect("passed");
    send(&mut plain);
    assert_eq!(fake.sent(), whole(None));
    // Once ended, nothing more goes out, a second whole response included.
    assert!(plain.send_data(Chunk::raw(Bytes::new())).is_err());
    assert!(
        plain
            .send_response(Response::new(()), Bytes::new(), false)
            .is_err()
    );
    assert_eq!(fake.sent(), []);

    let fake = Fake::whole();
    send(&mut Primed {
        inner: fake.clone(),
        ahead: None,
    });
    assert_eq!(fake.sent(), whole(None));

    let fake = Fake::whole();
    send(&mut Hinted::new(fake.clone(), Some(SlotId::new(3))));
    assert_eq!(fake.sent(), whole(Some("3")));

    let fake = Fake::whole();
    send(&mut adapted("/translate", &fake).expect("translated"));
    assert!(
        !fake
            .sent()
            .iter()
            .any(|sent| matches!(sent, Sent::Whole { .. })),
        "a translated body goes through the translator"
    );
}

/// What a router read ahead of the handler reaches the call's engine
/// through the adapter.
#[test]
fn the_adapter_hands_on_what_was_read_ahead() {
    let primed = Primed {
        inner: Fake::default(),
        ahead: Some(ReadAhead {
            read: vec![Bytes::from_static(b"abc")],
            released: 0,
            message: Bytes::new(),
            encoding: None,
            missing: true,
            ended: true,
            authorized: false,
        }),
    };
    let mut stream = AdaptedStream::plain(primed);
    assert_eq!(stream.read_ahead().map(ReadAhead::len), Some(3));
    stream.read_ahead_mut().expect("read ahead").released = 3;
    let ahead = stream.take_read_ahead().expect("read ahead");
    assert_eq!(ahead.released, 3);
    assert!(stream.read_ahead().is_none());
}

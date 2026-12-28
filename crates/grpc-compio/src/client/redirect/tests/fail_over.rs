//! Failing over: a call marked idempotent whose stream broke before the
//! response headers is sent again on another server, once; any other call
//! fails as it broke.

use super::*;
use crate::request::Idempotent;

/// [`setup`] for a call marked idempotent or not.
fn marked(first: &Fake, next: &[&Fake], limit: usize, idempotent: bool) -> Setup {
    let mut extensions = http::Extensions::new();
    extensions.insert(Idempotent(idempotent));
    setup_call(first, next, limit, extensions)
}

/// The stream's server is lost before it answers.
fn lost_unanswered(fake: &Fake) {
    fake.set(|w| w.head = Some(Err(Status::unavailable("connection reset"))));
}

#[test]
fn an_idempotent_call_lost_unanswered_is_sent_again_elsewhere() {
    let (a, b) = (Fake::default(), Fake::default());
    let Setup {
        channel,
        mut stream,
    } = marked(&a, &[&b], 1024, true);
    stream.send_data(chunk(b"one")).expect("sent");
    stream.send_last_data(chunk(b"two")).expect("sent");
    lost_unanswered(&a);
    b.respond(&[b"answer"], status(Code::Ok));

    let head = head_of(&mut stream).expect("b's head");
    assert!(!head.end_stream);
    assert_eq!(data_of(&mut stream).expect("data").expect("ok"), "answer");
    assert!(data_of(&mut stream).is_none());
    assert_eq!(trailers_of(&mut stream), Some(status(Code::Ok)));
    assert_eq!(b.sent(), [&b"one"[..], b"two"], "sent again");
    assert!(b.ended(), "ended again");
    assert_eq!(a.0.borrow().resets, [Reset::NoError], "a is let go");
    assert_eq!(*channel.lost.borrow(), [0], "a, the call's first server");
    assert_eq!(*channel.failed_over.borrow(), [0]);
    assert!(channel.followed.borrow().is_empty());
}

#[test]
fn a_call_lost_after_its_headers_is_not_sent_again() {
    let (a, b) = (Fake::default(), Fake::default());
    let Setup {
        channel,
        mut stream,
    } = marked(&a, &[&b], 1024, true);
    stream.close_send();
    a.set(|w| {
        w.head = Some(Ok(head(false, HeaderMap::new())));
        w.body_fails = Some(Status::unavailable("connection reset"));
    });
    head_of(&mut stream).expect("a's headers");
    let failed = data_of(&mut stream).expect("an error").expect_err("lost");
    assert_eq!(failed.code(), Code::Unavailable);
    assert!(channel.failed_over.borrow().is_empty());
    assert!(b.sent().is_empty(), "b never opened");
}

#[test]
fn a_second_loss_fails_the_call() {
    let (a, b, c) = (Fake::default(), Fake::default(), Fake::default());
    let Setup {
        channel,
        mut stream,
    } = marked(&a, &[&b, &c], 1024, true);
    stream.close_send();
    lost_unanswered(&a);
    lost_unanswered(&b);
    c.respond(&[b"m"], status(Code::Ok));
    let failed = head_of(&mut stream).err().expect("b was lost too");
    assert_eq!(failed.code(), Code::Unavailable);
    assert_eq!(*channel.lost.borrow(), [0, 1], "a, then b");
    assert_eq!(*channel.failed_over.borrow(), [0], "once");
    assert!(c.sent().is_empty() && !c.ended(), "c never opened");
}

#[test]
fn a_call_not_marked_idempotent_is_not_sent_again() {
    for idempotent in [None, Some(false)] {
        let (a, b) = (Fake::default(), Fake::default());
        let mut extensions = http::Extensions::new();
        if let Some(idempotent) = idempotent {
            extensions.insert(Idempotent(idempotent));
        }
        let Setup {
            channel,
            mut stream,
        } = setup_call(&a, &[&b], 1024, extensions);
        lost_unanswered(&a);
        let failed = head_of(&mut stream).err().expect("a was lost");
        assert_eq!(failed.code(), Code::Unavailable);
        assert_eq!(*channel.lost.borrow(), [0], "the server is still forgotten");
        assert!(channel.failed_over.borrow().is_empty());
    }
}

#[test]
fn a_lost_call_whose_request_outgrew_the_buffer_fails() {
    let (a, b) = (Fake::default(), Fake::default());
    let Setup {
        channel,
        mut stream,
    } = marked(&a, &[&b], 4, true);
    stream.send_data(chunk(b"12345")).expect("sent, not kept");
    lost_unanswered(&a);
    let failed = head_of(&mut stream).err().expect("a was lost");
    assert_eq!(failed.code(), Code::Unavailable);
    assert!(channel.failed_over.borrow().is_empty());
}

#[test]
fn a_lost_call_out_of_redirects_fails() {
    let fakes: [Fake; 4] = Default::default();
    let Setup {
        channel,
        mut stream,
    } = marked(&fakes[0], &[&fakes[1], &fakes[2], &fakes[3]], 1024, true);
    fakes[0].trailers_only(redirect("b:2"));
    fakes[1].trailers_only(redirect("c:3"));
    fakes[2].trailers_only(redirect("d:4"));
    lost_unanswered(&fakes[3]);
    let failed = head_of(&mut stream).err().expect("d was lost");
    assert_eq!(failed.code(), Code::Unavailable);
    assert_eq!(channel.followed.borrow().len(), 3);
    assert!(
        channel.failed_over.borrow().is_empty(),
        "a fail-over counts against the redirects"
    );
    assert_eq!(*channel.lost.borrow(), [3]);
}

#[test]
fn other_failures_and_refused_streams_are_not_sent_again() {
    for (status, refused) in [
        (Status::cancelled("gone"), false),
        (Status::internal("broken"), false),
        (Status::unavailable("refused"), true),
    ] {
        let (a, b) = (Fake::default(), Fake::default());
        let Setup {
            channel,
            mut stream,
        } = marked(&a, &[&b], 1024, true);
        a.set(|w| {
            w.head = Some(Err(status.clone()));
            w.refused = refused;
        });
        let failed = head_of(&mut stream).err().expect("failed");
        assert_eq!(failed.code(), status.code());
        assert!(channel.failed_over.borrow().is_empty(), "{status:?}");
    }
}

#[test]
fn a_lost_call_no_other_server_takes_fails() {
    let a = Fake::default();
    let Setup {
        channel,
        mut stream,
    } = marked(&a, &[], 1024, true);
    lost_unanswered(&a);
    let failed = head_of(&mut stream).err().expect("nowhere to go");
    assert_eq!(failed.code(), Code::Unavailable);
    assert_eq!(*channel.failed_over.borrow(), [0]);
}

#[test]
fn a_lost_call_without_its_channel_fails() {
    let a = Fake::default();
    let Setup {
        channel,
        mut stream,
    } = marked(&a, &[], 1024, true);
    drop(channel);
    lost_unanswered(&a);
    let failed = head_of(&mut stream).err().expect("lost");
    assert_eq!(failed.code(), Code::Unavailable);
}

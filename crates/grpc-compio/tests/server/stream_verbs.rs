//! The server's low-level stream verbs, shared with the client's
//! `ClientStream`: `Requests::message`, `Responses::send_message` and
//! `Responses::send_last_message`. Runs on compio and under the
//! deterministic runtime.

use crate::common;

use std::cell::RefCell;
use std::rc::Rc;

use bytes::Bytes;
use common::script::{path, script};
use common::{call, connect, framed, request, start};
use grpc_compio::server::{Call, Server};
use grpc_compio::{Code, Status, rt};

#[test]
fn a_send_after_the_last_message_fails() {
    rt::test(|| async {
        let late: Rc<RefCell<Option<Code>>> = Rc::default();
        let seen = late.clone();
        let handler = script(move |mut call: Call| {
            let seen = seen.clone();
            async move {
                let Ok(Some(message)) = call.requests.message().await else {
                    return Status::internal("no request");
                };
                call.responses.send_message(message.clone()).await.unwrap();
                call.responses
                    .send_last_message(message.clone())
                    .await
                    .unwrap();
                let after = call.responses.send_message(message).await;
                *seen.borrow_mut() = after.err().map(|status| status.code());
                Status::ok("")
            }
        });
        let server = start(handler, Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let answer = call(&mut h2, request(&path("Echo"), &[]), framed(b"hi")).await;
        assert_eq!(answer.code(), Code::Ok);
        assert_eq!(
            answer.messages(),
            vec![Bytes::from_static(b"hi"), Bytes::from_static(b"hi")]
        );
        assert_eq!(*late.borrow(), Some(Code::Internal));
        server.shutdown().await;
    });
}

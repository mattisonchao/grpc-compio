use std::cell::RefCell;

use bytes::Bytes;
use http::HeaderMap;

use super::CallHandle;
use super::call::CallState;
use super::stream::ServerStream;
use crate::Status;
use crate::codec::{CompressionEncoding, ToSend};

impl<S: ServerStream> CallHandle for RefCell<CallState<S>> {
    fn buffered(&self) -> usize {
        self.borrow().buffered()
    }

    fn is_end_stream(&self) -> bool {
        self.borrow().is_end_stream()
    }

    fn poll_next(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Option<Bytes>, Status>> {
        self.borrow_mut().poll_next(cx)
    }

    fn poll_send(
        &self,
        cx: &mut std::task::Context<'_>,
        message: &mut Option<ToSend>,
    ) -> std::task::Poll<Result<(), Status>> {
        self.borrow_mut().poll_send(cx, message)
    }

    fn request_headers(&self) {
        self.borrow_mut().request_headers();
    }

    fn fail(&self, status: Status) -> Status {
        self.borrow_mut().fail(status)
    }

    fn set_initial_metadata(&self, metadata: HeaderMap) {
        self.borrow_mut().set_initial_metadata(metadata);
    }

    fn set_max_message_len(&self, len: usize) {
        self.borrow_mut().set_max_message_len(len);
    }

    fn set_encoding(&self, encoding: Option<CompressionEncoding>) {
        self.borrow_mut().set_encoding(encoding);
    }

    fn last_compressed(&self) -> bool {
        self.borrow().last_compressed()
    }

    fn add_hook(&self, hook: Box<dyn crate::service::CallHook>) {
        self.borrow_mut().add_hook(hook);
    }
}

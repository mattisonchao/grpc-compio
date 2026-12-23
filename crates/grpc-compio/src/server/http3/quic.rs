//! The QUIC side of h3 on the server: compio-quic's h3 glue, except that
//! the sending half of each request stream stays in reach of its call,
//! which watches it for the client's STOP_SENDING.
//!
//! A client that abandons a request stops both directions (RFC 9114
//! 4.1.1). Once the request has arrived whole, its RESET_STREAM changes
//! nothing on our side and only the STOP_SENDING on the response tells.
//! h3 reports that to a send in flight only, so without this a unary call
//! whose handler is still working would run until its deadline.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::pin::pin;
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, ready};

use bytes::{Buf, Bytes};
use compio::quic::h3::error::Code;
use compio::quic::h3::quic::{
    self, ConnectionErrorIncoming, StreamErrorIncoming, StreamId, WriteBuf,
};
use compio::quic::{Connection, RecvStream, SendStream, VarInt, WriteError};

use crate::transport::http3::accept_gate::AcceptGate;

/// The gated accepts of a connection's two kinds of stream.
#[derive(Default)]
struct Accepts {
    recv: AcceptGate,
    bidi: AcceptGate,
}

/// The halves of request streams whose call hasn't claimed them yet, by
/// stream ID.
type Unclaimed = Rc<RefCell<HashMap<u64, Halves>>>;

/// What a call watches of its request stream.
struct Halves {
    send: Weak<RefCell<SendStream>>,
    recv: Weak<RefCell<RecvStream>>,
}

/// A QUIC connection as h3 on the server uses it.
#[derive(Clone)]
pub(super) struct H3Quic {
    connection: Connection,
    unclaimed: Unclaimed,
    /// Request streams that came in 0-RTT early data, until their call
    /// asks ([`take_early`](Self::take_early)).
    early: Rc<RefCell<HashSet<u64>>>,
    /// The accepts of unidirectional and request streams: h3 polls them
    /// whenever the connection's task wakes (see [`AcceptGate`]). Shared
    /// with the clones h3 opens streams through, which never accept.
    accepts: Rc<RefCell<Accepts>>,
}

impl H3Quic {
    pub(super) fn new(connection: Connection) -> Self {
        H3Quic {
            connection,
            unclaimed: Rc::default(),
            early: Rc::default(),
            accepts: Rc::default(),
        }
    }

    /// The client's address now: it changes when the client migrates the
    /// connection or a NAT rebinds it, and QUIC moves to the new path.
    pub(super) fn remote_address(&self) -> SocketAddr {
        self.connection.remote_address()
    }

    /// The watches on request stream `id`, for its call: its sending half
    /// for the client's STOP_SENDING, its receiving half for the client's
    /// RESET_STREAM. Once.
    pub(super) fn claim(&self, id: StreamId) -> Option<(Stopped, Reset)> {
        let halves = self.unclaimed.borrow_mut().remove(&id.into_inner())?;
        Some((Stopped(halves.send), Reset(halves.recv)))
    }

    /// Whether request stream `id` came in 0-RTT early data, which an
    /// attacker may have replayed; once.
    pub(super) fn take_early(&self, id: StreamId) -> bool {
        self.early.borrow_mut().remove(&id.into_inner())
    }

    fn bidi<B>(&self, send: SendStream, recv: RecvStream) -> H3Bidi<B> {
        let id = u64::from(send.id());
        if recv.is_0rtt() {
            self.early.borrow_mut().insert(id);
        }
        let stream = Rc::new(RefCell::new(send));
        let recv = Rc::new(RefCell::new(recv));
        self.unclaimed.borrow_mut().insert(
            id,
            Halves {
                send: Rc::downgrade(&stream),
                recv: Rc::downgrade(&recv),
            },
        );
        H3Bidi {
            send: H3Send {
                stream,
                id: StreamId::try_from(id).expect("QUIC stream IDs fit a varint"),
                pending: None,
                unclaimed: self.unclaimed.clone(),
                buf: PhantomData,
            },
            recv: H3Recv(recv),
        }
    }
}

/// Watches a request stream's sending half for the client's STOP_SENDING.
pub(crate) struct Stopped(Weak<RefCell<SendStream>>);

impl Stopped {
    /// Ready once the client has stopped the response, or the connection
    /// is lost. Pending for good once the response half has gone.
    pub(crate) fn poll(&self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(stream) = self.0.upgrade() else {
            return Poll::Pending;
        };
        let Ok(mut stream) = stream.try_borrow_mut() else {
            return Poll::Pending;
        };
        match pin!(stream.stopped()).poll(cx) {
            Poll::Ready(Ok(Some(_)) | Err(_)) => Poll::Ready(()),
            // Finished and acknowledged, or reset by us: nothing to see.
            Poll::Ready(Ok(None)) | Poll::Pending => Poll::Pending,
        }
    }
}

/// Watches a request stream's receiving half for the client's RESET_STREAM,
/// without reading: a reset seen this way doesn't wait behind request data
/// the call hasn't read (RFC 9114 §4.1.2).
pub(crate) struct Reset(Weak<RefCell<RecvStream>>);

impl Reset {
    /// Ready once the client has reset the request, or the connection is
    /// lost. Pending for good once the request half has gone, or ended.
    pub(crate) fn poll(&self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(stream) = self.0.upgrade() else {
            return Poll::Pending;
        };
        let Ok(mut stream) = stream.try_borrow_mut() else {
            return Poll::Pending;
        };
        match pin!(stream.received_reset()).poll(cx) {
            Poll::Ready(Ok(Some(_)) | Err(_)) => Poll::Ready(()),
            // Finished by the client, or stopped by us: nothing to see.
            Poll::Ready(Ok(None)) | Poll::Pending => Poll::Pending,
        }
    }
}

/// A request stream: compio-quic's halves, shared with the call's
/// [`Stopped`] and [`Reset`].
pub(super) struct H3Bidi<B> {
    send: H3Send<B>,
    recv: H3Recv,
}

/// The receiving half of a request stream, as h3 reads it.
pub(super) struct H3Recv(Rc<RefCell<RecvStream>>);

impl quic::RecvStream for H3Recv {
    type Buf = Bytes;

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Self::Buf>, StreamErrorIncoming>> {
        quic::RecvStream::poll_data(&mut *self.0.borrow_mut(), cx)
    }

    fn stop_sending(&mut self, error_code: u64) {
        quic::RecvStream::stop_sending(&mut *self.0.borrow_mut(), error_code);
    }

    fn recv_id(&self) -> StreamId {
        quic::RecvStream::recv_id(&*self.0.borrow())
    }
}

/// The sending half of a request stream.
pub(super) struct H3Send<B> {
    stream: Rc<RefCell<SendStream>>,
    id: StreamId,
    /// What h3 handed over and QUIC hasn't taken yet.
    pending: Option<Bytes>,
    unclaimed: Unclaimed,
    buf: PhantomData<fn(B)>,
}

impl<B: Buf> quic::SendStream<B> for H3Send<B> {
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        while let Some(data) = self.pending.as_mut().filter(|data| !data.is_empty()) {
            let mut stream = self.stream.borrow_mut();
            // Cancel-safe: a write that can't go through takes nothing.
            ready!(pin!(stream.write_chunks(std::slice::from_mut(data))).poll(cx))?;
        }
        self.pending = None;
        Poll::Ready(Ok(()))
    }

    fn send_data<T: Into<WriteBuf<B>>>(&mut self, data: T) -> Result<(), StreamErrorIncoming> {
        if self.pending.is_some() {
            return Err(WriteError::NotReady.into());
        }
        let mut data = data.into();
        self.pending = Some(data.copy_to_bytes(data.remaining()));
        Ok(())
    }

    fn poll_finish(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        let finished = self.stream.borrow_mut().finish();
        Poll::Ready(finished.map_err(|_| WriteError::ClosedStream.into()))
    }

    fn reset(&mut self, reset_code: u64) {
        let code = VarInt::from_u64(reset_code).unwrap_or(VarInt::MAX);
        let _ = self.stream.borrow_mut().reset(code);
    }

    fn send_id(&self) -> StreamId {
        self.id
    }
}

impl<B> Drop for H3Send<B> {
    fn drop(&mut self) {
        self.unclaimed.borrow_mut().remove(&self.id.into_inner());
    }
}

impl<B: Buf> quic::BidiStream<B> for H3Bidi<B> {
    type SendStream = H3Send<B>;
    type RecvStream = H3Recv;

    fn split(self) -> (Self::SendStream, Self::RecvStream) {
        (self.send, self.recv)
    }
}

impl<B> quic::RecvStream for H3Bidi<B> {
    type Buf = Bytes;

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Self::Buf>, StreamErrorIncoming>> {
        quic::RecvStream::poll_data(&mut self.recv, cx)
    }

    fn stop_sending(&mut self, error_code: u64) {
        quic::RecvStream::stop_sending(&mut self.recv, error_code);
    }

    fn recv_id(&self) -> StreamId {
        quic::RecvStream::recv_id(&self.recv)
    }
}

impl<B: Buf> quic::SendStream<B> for H3Bidi<B> {
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        self.send.poll_ready(cx)
    }

    fn send_data<T: Into<WriteBuf<B>>>(&mut self, data: T) -> Result<(), StreamErrorIncoming> {
        self.send.send_data(data)
    }

    fn poll_finish(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        self.send.poll_finish(cx)
    }

    fn reset(&mut self, reset_code: u64) {
        quic::SendStream::<B>::reset(&mut self.send, reset_code);
    }

    fn send_id(&self) -> StreamId {
        self.send.id
    }
}

impl<B: Buf> quic::OpenStreams<B> for H3Quic {
    type BidiStream = H3Bidi<B>;
    type SendStream = compio::quic::h3::SendStream<B>;

    fn poll_open_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, StreamErrorIncoming>> {
        // Cancel-safe: a stream opens only when the poll is ready.
        let (send, recv) = ready!(pin!(self.connection.open_bi_wait()).poll(cx))?;
        Poll::Ready(Ok(self.bidi(send, recv)))
    }

    fn poll_open_send(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::SendStream, StreamErrorIncoming>> {
        quic::OpenStreams::<B>::poll_open_send(&mut self.connection, cx)
    }

    fn close(&mut self, code: Code, reason: &[u8]) {
        quic::OpenStreams::<B>::close(&mut self.connection, code, reason);
    }
}

impl<B: Buf> quic::Connection<B> for H3Quic {
    type RecvStream = RecvStream;
    type OpenStreams = H3Quic;

    fn poll_accept_recv(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::RecvStream, ConnectionErrorIncoming>> {
        let connection = &mut self.connection;
        self.accepts.borrow_mut().recv.poll(cx, |cx| {
            quic::Connection::<B>::poll_accept_recv(connection, cx)
        })
    }

    fn poll_accept_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, ConnectionErrorIncoming>> {
        let connection = &self.connection;
        // Cancel-safe: a stream is accepted only when the poll is ready.
        let (send, recv) = ready!(
            self.accepts
                .borrow_mut()
                .bidi
                .poll(cx, |cx| pin!(connection.accept_bi()).poll(cx))
        )?;
        Poll::Ready(Ok(self.bidi(send, recv)))
    }

    fn opener(&self) -> Self::OpenStreams {
        self.clone()
    }
}

#[cfg(test)]
mod quic_tests;

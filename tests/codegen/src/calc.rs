//! A service implementing `Math`.

use std::cell::Cell;
use std::rc::Rc;

use futures_util::stream::{self, StreamExt};
use grpc_compio::codec::Streaming;
use grpc_compio::{Request, Response, Status};

use crate::pb::Num;
use crate::pb::math_server::Math;

/// Implements `Math`. Counts the calls it serves in an `Rc<Cell>`: handlers need no `Send`.
#[derive(Default)]
pub struct Calc {
    /// How many calls it has served.
    pub calls: Rc<Cell<usize>>,
}

/// The stream `Count` answers with.
pub type NumStream = stream::LocalBoxStream<'static, Result<Num, Status>>;

impl Math for Calc {
    async fn double(&self, request: Request<Num>) -> Result<Response<Num>, Status> {
        self.calls.set(self.calls.get() + 1);
        let tag = request.metadata().get("x-tag").cloned();
        let value = request.into_inner().value;
        if value < 0 {
            return Err(Status::invalid_argument("negative"));
        }
        let mut response = Response::new(Num { value: value * 2 });
        // Echoes the `x-tag` request metadata.
        if let Some(tag) = tag {
            response.metadata_mut().insert("x-tag", tag);
        }
        Ok(response)
    }

    async fn sum(&self, request: Request<Streaming<Num>>) -> Result<Response<Num>, Status> {
        self.calls.set(self.calls.get() + 1);
        let mut stream = request.into_inner();
        let mut value = 0;
        while let Some(n) = stream.message().await? {
            value += n.value;
        }
        Ok(Response::new(Num { value }))
    }

    type CountStream = NumStream;

    async fn count(&self, request: Request<Num>) -> Result<Response<NumStream>, Status> {
        self.calls.set(self.calls.get() + 1);
        let n = request.into_inner().value;
        Ok(Response::new(
            stream::iter((0..n).map(|value| Ok(Num { value }))).boxed_local(),
        ))
    }

    type EchoStream =
        futures_util::stream::Map<Streaming<Num>, fn(Result<Num, Status>) -> Result<Num, Status>>;

    async fn echo(
        &self,
        request: Request<Streaming<Num>>,
    ) -> Result<Response<Self::EchoStream>, Status> {
        self.calls.set(self.calls.get() + 1);
        let double: fn(Result<Num, Status>) -> Result<Num, Status> =
            |n| n.map(|n| Num { value: n.value * 2 });
        Ok(Response::new(request.into_inner().map(double)))
    }
}

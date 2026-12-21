//! A fake LRS server (gRFC A27's load reporting).

#[allow(clippy::wildcard_imports)]
use super::*;

/// One LRS stream as the fake server sees it.
pub(crate) struct LrsStream {
    requests: Streaming<LoadStatsRequest>,
    responses: Rc<Queue<Result<LoadStatsResponse, Status>>>,
}

impl LrsStream {
    pub(crate) async fn request(&mut self) -> LoadStatsRequest {
        rt::timeout(WAIT, self.requests.message())
            .await
            .expect("an LRS request in time")
            .expect("an OK stream")
            .expect("a request")
    }

    pub(crate) fn respond(&self, r: LoadStatsResponse) {
        self.responses.push(Ok(r));
    }

    pub(crate) fn fail(&self) {
        self.responses
            .push(Err(Status::new(Code::Unavailable, "LRS server restarting")));
    }
}

pub(crate) struct LrsResponses(Rc<Queue<Result<LoadStatsResponse, Status>>>);

impl Stream for LrsResponses {
    type Item = Result<LoadStatsResponse, Status>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_pop(cx)
    }
}

#[derive(Clone, Default)]
pub(crate) struct FakeLrs {
    streams: Rc<Queue<LrsStream>>,
}

impl LoadReportingService for FakeLrs {
    type StreamLoadStatsStream = LrsResponses;

    async fn stream_load_stats(
        &self,
        request: Request<Streaming<LoadStatsRequest>>,
    ) -> Result<Response<LrsResponses>, Status> {
        let responses = Rc::new(Queue::default());
        self.streams.push(LrsStream {
            requests: request.into_inner(),
            responses: responses.clone(),
        });
        Ok(Response::new(LrsResponses(responses)))
    }
}

impl Fake {
    pub(crate) async fn next_lrs_stream(&self) -> LrsStream {
        self.lrs.streams.pop().await
    }
}

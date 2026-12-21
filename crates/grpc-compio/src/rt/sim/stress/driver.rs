//! [`Stress`]: the client side of a stress run, and its [`Report`].

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use super::codec::RawCodec;
use super::message::{Numbered, Seen, parse, parse_quad, quad};
use super::service::{BIDI, CLIENT_STREAM, READ_DELAY, SERVER_STREAM};
use crate::client::{Channel, Grpc};
use crate::metadata::MetadataValue;
use crate::{Code, Request, Status, rt};

/// How long past its deadline a stream may run before it counts as hung.
const GRACE: Duration = Duration::from_secs(10);

/// Which way a stress stream's messages flow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Kind {
    /// Both ways: the server echoes every message back.
    Bidi,
    /// From the client; the server answers with what it saw.
    ClientStream,
    /// From the server, as many as the client asks for.
    ServerStream,
}

/// A stress run: `streams` streams at once of `kind`, `messages` messages
/// of `size` bytes each, read slowly when asked.
#[derive(Debug, Clone)]
#[must_use = "a stress run does nothing until `run` is called"]
pub struct Stress {
    kind: Kind,
    streams: u64,
    messages: u64,
    size: usize,
    slow_reader: Duration,
    deadline: Duration,
}

impl Stress {
    /// One stream of 100 messages of 64 bytes, read at once, with a
    /// deadline of a minute.
    pub fn new(kind: Kind) -> Self {
        Self {
            kind,
            streams: 1,
            messages: 100,
            size: 64,
            slow_reader: Duration::ZERO,
            deadline: Duration::from_secs(60),
        }
    }

    /// How many streams run at once.
    pub fn streams(mut self, streams: u64) -> Self {
        self.streams = streams;
        self
    }

    /// How many messages each stream sends.
    pub fn messages(mut self, messages: u64) -> Self {
        self.messages = messages;
        self
    }

    /// The size of each message, at least 16 bytes.
    pub fn size(mut self, size: usize) -> Self {
        self.size = size;
        self
    }

    /// Has the receiving side (the server for bidirectional and client
    /// streams, the client for server streams) wait this long before each
    /// read, so the sender's flow-control window fills.
    pub fn slow_reader(mut self, delay: Duration) -> Self {
        self.slow_reader = delay;
        self
    }

    /// Each stream's deadline.
    pub fn deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }

    /// Runs the streams on `channel` until each ends, or hangs past its
    /// deadline.
    pub async fn run(&self, channel: &Channel) -> Report {
        let running: Vec<_> = (0..self.streams)
            .map(|stream| rt::spawn(self.clone().one(channel.clone(), stream)))
            .collect();
        let mut streams = Vec::with_capacity(running.len());
        for (stream, task) in (0..).zip(running) {
            streams.push(task.await.unwrap_or_else(|_| self.report(stream)));
        }
        Report { streams }
    }

    /// An empty report of `stream`: hung, nothing seen.
    fn report(&self, stream: u64) -> StreamReport {
        StreamReport {
            stream,
            kind: self.kind,
            status: None,
            expected: self.messages,
            received: 0,
            lost: 0,
            duplicated: 0,
            reordered: 0,
            foreign: 0,
        }
    }

    /// Runs stream `stream`.
    async fn one(self, channel: Channel, stream: u64) -> StreamReport {
        let seen = Rc::new(RefCell::new(Seen::default()));
        let foreign = Rc::new(RefCell::new(0));
        let ran = rt::timeout(
            self.deadline + GRACE,
            self.drive(channel, stream, seen.clone(), foreign.clone()),
        )
        .await;
        let mut report = self.report(stream);
        let seen = seen.borrow();
        report.received = seen.received;
        report.lost = seen.gaps();
        report.duplicated = seen.duplicated;
        report.reordered = seen.reordered;
        report.foreign = *foreign.borrow();
        match ran {
            Ok(Ok(summary)) => {
                report.status = Some(Status::new(Code::Ok, ""));
                // A client stream's counts are the server's.
                if let Some([received, lost, duplicated, reordered]) = summary {
                    (report.received, report.lost) = (received, lost);
                    (report.duplicated, report.reordered) = (duplicated, reordered);
                }
            }
            Ok(Err(status)) => report.status = Some(status),
            Err(_) => {}
        }
        report
    }

    /// The stream's calls; a client stream returns the server's summary.
    async fn drive(
        &self,
        channel: Channel,
        stream: u64,
        seen: Rc<RefCell<Seen>>,
        foreign: Rc<RefCell<u64>>,
    ) -> Result<Option<[u64; 4]>, Status> {
        let client = Grpc::new(channel);
        let messages = Numbered::new(stream, self.messages, self.size);
        let delay = u64::try_from(self.slow_reader.as_micros()).unwrap_or(u64::MAX);
        let see = |message| -> Result<(), Status> {
            let (of, seq) = parse(message)?;
            match of == stream {
                true => seen.borrow_mut().see(seq),
                false => *foreign.borrow_mut() += 1,
            }
            Ok(())
        };
        match self.kind {
            Kind::Bidi => {
                let mut request = Request::new(messages);
                request.set_timeout(self.deadline);
                request
                    .metadata_mut()
                    .insert(READ_DELAY, MetadataValue::from(delay));
                let mut responses = client
                    .streaming(request, BIDI, RawCodec)
                    .await?
                    .into_inner();
                while let Some(message) = responses.message().await? {
                    see(message)?;
                }
                Ok(None)
            }
            Kind::ClientStream => {
                let mut request = Request::new(messages);
                request.set_timeout(self.deadline);
                request
                    .metadata_mut()
                    .insert(READ_DELAY, MetadataValue::from(delay));
                let summary = client
                    .client_streaming(request, CLIENT_STREAM, RawCodec)
                    .await?
                    .into_inner();
                parse_quad(summary).map(Some)
            }
            Kind::ServerStream => {
                let size = u64::try_from(self.size).unwrap_or(u64::MAX);
                let mut request = Request::new(quad([stream, self.messages, size, 0]));
                request.set_timeout(self.deadline);
                let mut responses = client
                    .server_streaming(request, SERVER_STREAM, RawCodec)
                    .await?
                    .into_inner();
                loop {
                    if !self.slow_reader.is_zero() {
                        rt::sleep(self.slow_reader).await;
                    }
                    match responses.message().await? {
                        Some(message) => see(message)?,
                        None => return Ok(None),
                    }
                }
            }
        }
    }
}

/// How one stream of a stress run went.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StreamReport {
    /// The stream's number in its run, from 0.
    pub stream: u64,
    pub kind: Kind,
    /// The status it ended with; `None` if it hung past its deadline.
    pub status: Option<Status>,
    /// The messages it was to carry.
    pub expected: u64,
    /// The messages the receiver got, duplicates included.
    pub received: u64,
    /// The messages missing before the last one received.
    pub lost: u64,
    pub duplicated: u64,
    /// The messages that came after a later one.
    pub reordered: u64,
    /// Messages of another stream that came on this one.
    pub foreign: u64,
}

impl StreamReport {
    /// Whether the stream ended OK.
    pub fn is_ok(&self) -> bool {
        self.status.as_ref().is_some_and(|s| s.code() == Code::Ok)
    }
}

/// How a stress run went: a [`StreamReport`] per stream.
#[derive(Debug, Clone)]
pub struct Report {
    streams: Vec<StreamReport>,
}

impl Report {
    /// Every stream's report, by stream.
    pub fn streams(&self) -> &[StreamReport] {
        &self.streams
    }

    /// The streams that ended OK.
    pub fn ok(&self) -> usize {
        self.streams.iter().filter(|s| s.is_ok()).count()
    }

    /// The streams that ended with an error status.
    pub fn failed(&self) -> usize {
        let failed = self
            .streams
            .iter()
            .filter(|s| s.status.is_some() && !s.is_ok());
        failed.count()
    }

    /// Checks the invariants: every stream ended with a status within its
    /// deadline; no stream lost, duplicated or reordered a message, or got
    /// another stream's; and every stream that ended OK carried all of its
    /// messages. A stream that failed may have carried fewer, but always a
    /// prefix without gaps.
    pub fn check(&self) -> Result<(), StressError> {
        for report in &self.streams {
            let stream = report.stream;
            if report.status.is_none() {
                return Err(StressError::Hung { stream });
            }
            let (count, error): (u64, fn(u64, u64) -> StressError) = if report.foreign > 0 {
                (report.foreign, |stream, count| StressError::Foreign {
                    stream,
                    count,
                })
            } else if report.duplicated > 0 {
                (report.duplicated, |stream, count| StressError::Duplicated {
                    stream,
                    count,
                })
            } else if report.reordered > 0 {
                (report.reordered, |stream, count| StressError::Reordered {
                    stream,
                    count,
                })
            } else {
                (report.lost, |stream, count| StressError::Lost {
                    stream,
                    count,
                })
            };
            if count > 0 {
                return Err(error(stream, count));
            }
            if report.is_ok() && report.received < report.expected {
                return Err(StressError::Incomplete {
                    stream,
                    received: report.received,
                    expected: report.expected,
                });
            }
        }
        Ok(())
    }
}

/// A stress run that broke an invariant.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum StressError {
    /// A stream ran past its deadline without ending.
    #[error("stream {stream} hung past its deadline")]
    Hung { stream: u64 },
    #[error("stream {stream} got {count} messages of other streams")]
    Foreign { stream: u64, count: u64 },
    #[error("stream {stream} duplicated {count} messages")]
    Duplicated { stream: u64, count: u64 },
    #[error("stream {stream} reordered {count} messages")]
    Reordered { stream: u64, count: u64 },
    #[error("stream {stream} lost {count} messages")]
    Lost { stream: u64, count: u64 },
    /// A stream ended OK without all of its messages.
    #[error("stream {stream} ended OK with {received} of {expected} messages")]
    Incomplete {
        stream: u64,
        received: u64,
        expected: u64,
    },
}

#[cfg(test)]
mod tests;

//! Where binary log entries go.

use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};

use prost::Message;

use super::pb::GrpcLogEntry;

/// Takes the entries of a [`BinaryLog`](super::BinaryLog), one at a time,
/// in the order the events happened on each call.
///
/// `write` runs inline with the call, on its core: a sink should be quick
/// (buffer, or hand off). It handles its own failures; the call goes on
/// either way.
pub trait Sink: 'static {
    /// Takes one entry.
    fn write(&self, entry: GrpcLogEntry);
}

impl<S: Sink + ?Sized> Sink for std::rc::Rc<S> {
    fn write(&self, entry: GrpcLogEntry) {
        (**self).write(entry);
    }
}

impl<S: Sink + ?Sized> Sink for Arc<S> {
    fn write(&self, entry: GrpcLogEntry) {
        (**self).write(entry);
    }
}

/// A sink writing entries to a file, each as a 4-byte big-endian length
/// followed by the encoded `GrpcLogEntry`; [`read_entries`] reads them
/// back.
///
/// Clones share the file, so one sink can serve the logs of every core
/// (writes take a lock). Writes are buffered: [`flush`](FileSink::flush)
/// pushes them out and reports the first write that failed. The buffer
/// is flushed when the last clone is dropped, too.
#[derive(Clone)]
pub struct FileSink {
    state: Arc<Mutex<State>>,
}

struct State {
    out: BufWriter<File>,
    /// The first failed write; later entries are dropped.
    failed: Option<io::Error>,
}

impl std::fmt::Debug for FileSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileSink").finish_non_exhaustive()
    }
}

impl FileSink {
    /// A sink writing to a new file at `path` (truncated if it exists).
    pub fn create(path: impl AsRef<Path>) -> io::Result<FileSink> {
        // A log on the host's disk (outside compio-sim's simulation).
        let file = grpc_compio::rt::on_the_real_disk(|| File::create(path))?;
        Ok(FileSink::from_file(file))
    }

    /// A sink writing to `file`.
    pub fn from_file(file: File) -> FileSink {
        FileSink {
            state: Arc::new(Mutex::new(State {
                out: BufWriter::new(file),
                failed: None,
            })),
        }
    }

    /// Writes out what is buffered. Fails with the first write that
    /// failed since the last flush, if any.
    pub fn flush(&self) -> io::Result<()> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(error) = state.failed.take() {
            return Err(error);
        }
        grpc_compio::rt::on_the_real_disk(|| state.out.flush())
    }
}

impl Drop for State {
    fn drop(&mut self) {
        // The buffered tail goes out here, on the host's disk, so the
        // `BufWriter` finds nothing left to write when it drops.
        let _ = grpc_compio::rt::on_the_real_disk(|| self.out.flush());
    }
}

impl Sink for FileSink {
    fn write(&self, entry: GrpcLogEntry) {
        let bytes = entry.encode_to_vec();
        let Ok(len) = u32::try_from(bytes.len()) else {
            // coverage: unreachable (an entry of 4 GiB or more; payload limits keep entries far smaller)
            return;
        };
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.failed.is_some() {
            return;
        }
        let out = &mut state.out;
        // A full buffer writes to the host's disk.
        let written = grpc_compio::rt::on_the_real_disk(|| {
            out.write_all(&len.to_be_bytes())
                .and_then(|()| out.write_all(&bytes))
        });
        if let Err(error) = written {
            state.failed = Some(error);
        }
    }
}

/// Why [`read_entries`] failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum ReadError {
    /// The data ends in the middle of an entry.
    #[error("the binary log ends in the middle of an entry")]
    Truncated,
    /// An entry is not a `GrpcLogEntry`.
    #[error("invalid binary log entry: {0}")]
    Decode(#[from] prost::DecodeError),
}

/// The entries of a binary log as [`FileSink`] writes them.
pub fn read_entries(mut data: &[u8]) -> Result<Vec<GrpcLogEntry>, ReadError> {
    let mut entries = Vec::new();
    while !data.is_empty() {
        let (len, rest) = data.split_first_chunk::<4>().ok_or(ReadError::Truncated)?;
        let len = u32::from_be_bytes(*len) as usize;
        if rest.len() < len {
            return Err(ReadError::Truncated);
        }
        let (entry, rest) = rest.split_at(len);
        entries.push(GrpcLogEntry::decode(entry)?);
        data = rest;
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_round_trip() {
        let dir = std::env::temp_dir().join(format!(
            "grpc-compio-logging-sink-{}-{}",
            std::process::id(),
            crate::capture::next_call_id()
        ));
        let sink = FileSink::create(&dir).unwrap();
        let entries: Vec<_> = (1..=3)
            .map(|i| GrpcLogEntry {
                call_id: 7,
                sequence_id_within_call: i,
                ..Default::default()
            })
            .collect();
        for entry in &entries {
            sink.clone().write(entry.clone());
        }
        sink.flush().unwrap();
        let data = std::fs::read(&dir).unwrap();
        std::fs::remove_file(&dir).unwrap();
        assert_eq!(read_entries(&data).unwrap(), entries);
        assert!(matches!(
            read_entries(&data[..data.len() - 1]),
            Err(ReadError::Truncated)
        ));
        assert!(matches!(read_entries(&[0, 0]), Err(ReadError::Truncated)));
    }
}

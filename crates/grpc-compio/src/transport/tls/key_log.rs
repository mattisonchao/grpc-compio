//! TLS key logging, for debugging: each session's secrets, written in the
//! NSS key log format that Wireshark reads to decrypt captured traffic.
//!
//! Off unless a config asks for it. Anyone who can read the file can
//! decrypt the traffic it covers.

use std::fmt;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use rustls::KeyLog;

use super::tls_error;
use crate::transport::Error;

/// The environment variable [`KeyLogTo::Env`] reads, as browsers, curl and
/// OpenSSL-based tools do.
pub(super) const SSLKEYLOGFILE: &str = "SSLKEYLOGFILE";

/// Where a config logs TLS secrets.
#[derive(Debug, Clone)]
pub(super) enum KeyLogTo {
    /// The file `SSLKEYLOGFILE` names, read when the config is built.
    /// Nothing when it isn't set.
    Env,
    /// This file.
    Path(PathBuf),
}

impl KeyLogTo {
    /// Opens the file. A path given explicitly must open; one from the
    /// environment that doesn't only logs a warning, as other tools treat
    /// `SSLKEYLOGFILE`.
    pub(super) fn open(&self) -> Result<Option<Arc<dyn KeyLog>>, Error> {
        match self {
            KeyLogTo::Env => {
                let Some(path) = std::env::var_os(SSLKEYLOGFILE).filter(|p| !p.is_empty()) else {
                    return Ok(None);
                };
                match KeyLogFile::open(Path::new(&path)) {
                    Ok(file) => Ok(Some(Arc::new(file))),
                    Err(error) => {
                        tracing::warn!(
                            path = %Path::new(&path).display(),
                            %error,
                            "cannot open the {SSLKEYLOGFILE} file; TLS keys are not logged"
                        );
                        Ok(None)
                    }
                }
            }
            KeyLogTo::Path(path) => match KeyLogFile::open(path) {
                Ok(file) => Ok(Some(Arc::new(file))),
                Err(error) => Err(tls_error(format!(
                    "cannot open the TLS key log file {}: {error}",
                    path.display()
                ))),
            },
        }
    }
}

/// A key log file, opened for appending: lines from several connections
/// and processes can share it.
struct KeyLogFile {
    file: File,
    path: PathBuf,
}

impl fmt::Debug for KeyLogFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyLogFile")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl KeyLogFile {
    /// Opens `path` for appending, readable by its owner only (on Unix): it
    /// holds secrets. A new file is created so; an existing one that group
    /// or others can read or write (left by curl or a browser, say) is
    /// made owner-only, and fails to open when that isn't allowed.
    fn open(path: &Path) -> io::Result<KeyLogFile> {
        let mut options = OpenOptions::new();
        options.append(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        // Debugging output: on the real disk, outside compio-sim.
        let file = crate::rt::on_the_real_disk(|| -> io::Result<std::fs::File> {
            let file = options.open(path)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = file.metadata()?.permissions().mode();
                if mode & 0o077 != 0 {
                    file.set_permissions(std::fs::Permissions::from_mode(mode & 0o700))
                        .map_err(|error| {
                            io::Error::new(
                                error.kind(),
                                format!(
                                    "the file is open to group or others (mode {:o}) and \
                                     can't be made owner-only: {error}",
                                    mode & 0o777
                                ),
                            )
                        })?;
                }
            }
            Ok(file)
        })?;
        Ok(KeyLogFile {
            file,
            path: path.to_owned(),
        })
    }
}

impl KeyLog for KeyLogFile {
    fn log(&self, label: &str, client_random: &[u8], secret: &[u8]) {
        let line = key_log_line(label, client_random, secret);
        // One append per line, so lines from concurrent handshakes don't
        // interleave. A failed write only loses debugging output.
        if let Err(error) = crate::rt::on_the_real_disk(|| (&self.file).write_all(line.as_bytes()))
        {
            tracing::debug!(path = %self.path.display(), %error, "TLS key log write failed");
        }
    }
}

/// One line of the NSS key log format: `<label> <client random> <secret>`,
/// both in lowercase hex.
fn key_log_line(label: &str, client_random: &[u8], secret: &[u8]) -> String {
    let mut line =
        String::with_capacity(label.len() + 2 * (client_random.len() + secret.len()) + 3);
    line.push_str(label);
    line.push(' ');
    push_hex(&mut line, client_random);
    line.push(' ');
    push_hex(&mut line, secret);
    line.push('\n');
    line
}

fn push_hex(out: &mut String, bytes: &[u8]) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    for byte in bytes {
        out.push(char::from(DIGITS[usize::from(byte >> 4)]));
        out.push(char::from(DIGITS[usize::from(byte & 0xf)]));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_are_label_then_hex() {
        assert_eq!(
            key_log_line("CLIENT_RANDOM", &[0x00, 0xab], &[0x0f, 0xf0, 0x7e]),
            "CLIENT_RANDOM 00ab 0ff07e\n"
        );
    }

    #[test]
    fn an_explicit_path_must_open() {
        let missing = std::env::temp_dir()
            .join(format!("grpc-compio-no-such-dir-{}", std::process::id()))
            .join("keys.log");
        let err = KeyLogTo::Path(missing).open().unwrap_err();
        assert!(err.to_string().contains("key log"), "{err}");
    }

    #[test]
    fn the_file_is_appended_to() {
        let path =
            std::env::temp_dir().join(format!("grpc-compio-key-log-unit-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let log = KeyLogTo::Path(path.clone()).open().unwrap().unwrap();
        log.log("A", &[1], &[2]);
        let again = KeyLogTo::Path(path.clone()).open().unwrap().unwrap();
        again.log("B", &[3], &[4]);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "A 01 02\nB 03 04\n"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(
                mode & 0o077,
                0,
                "the key log is readable by others: {mode:o}"
            );
        }
        let _ = std::fs::remove_file(&path);
    }

    /// A key log shows its path, not its file.
    #[test]
    fn debug_shows_the_path() {
        let path =
            std::env::temp_dir().join(format!("grpc-compio-key-log-debug-{}", std::process::id()));
        let log = KeyLogTo::Path(path.clone()).open().unwrap().unwrap();
        assert_eq!(
            format!("{log:?}"),
            format!("KeyLogFile {{ path: {path:?}, .. }}")
        );
        let _ = std::fs::remove_file(&path);
    }

    /// A failed write loses the line, with a debug event, and nothing else.
    #[test]
    fn a_failed_write_is_only_logged() {
        let path =
            std::env::temp_dir().join(format!("grpc-compio-key-log-ro-{}", std::process::id()));
        std::fs::write(&path, "").unwrap();
        // Read-only: every write fails.
        let log = KeyLogFile {
            file: File::open(&path).unwrap(),
            path: path.clone(),
        };
        let ((), events) = crate::transport::transport_tests::capture(|| log.log("A", &[1], &[2]));
        assert!(
            crate::transport::transport_tests::logged(&events, &["TLS key log write failed"]),
            "{events:?}"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "");
        let _ = std::fs::remove_file(&path);
    }

    /// A file open to others that can't be made owner-only (it isn't ours:
    /// `/dev/null`) fails to open, saying why. Skipped where `/dev/null`
    /// is ours (as root), so the test never changes it.
    #[cfg(unix)]
    #[test]
    fn a_file_open_to_others_that_cannot_be_made_owner_only_is_refused() {
        use std::os::unix::fs::MetadataExt;
        let probe =
            std::env::temp_dir().join(format!("grpc-compio-key-log-uid-{}", std::process::id()));
        std::fs::write(&probe, "").unwrap();
        let ours = std::fs::metadata(&probe).unwrap().uid();
        let _ = std::fs::remove_file(&probe);
        let null = Path::new("/dev/null");
        let Ok(meta) = std::fs::metadata(null) else {
            return;
        };
        if meta.uid() == ours || ours == 0 || meta.mode() & 0o077 == 0 {
            return;
        }
        let err = KeyLogTo::Path(null.to_owned()).open().unwrap_err();
        assert!(
            err.to_string().contains("can't be made owner-only"),
            "{err}"
        );
    }

    /// A file left readable by others (by curl or a browser, say) is made
    /// owner-only before secrets go into it.
    #[cfg(unix)]
    #[test]
    fn an_existing_file_readable_by_others_is_made_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let path = std::env::temp_dir().join(format!(
            "grpc-compio-key-log-existing-{}",
            std::process::id()
        ));
        std::fs::write(&path, "OLD 00 00\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let log = KeyLogTo::Path(path.clone()).open().unwrap().unwrap();
        log.log("A", &[1], &[2]);
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "mode {mode:o}");
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "OLD 00 00\nA 01 02\n"
        );
        let _ = std::fs::remove_file(&path);
    }
}

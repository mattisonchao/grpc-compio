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
    let path = std::env::temp_dir().join(format!("grpc-compio-key-log-ro-{}", std::process::id()));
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

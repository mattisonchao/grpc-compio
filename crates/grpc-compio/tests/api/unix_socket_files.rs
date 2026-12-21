//! `rt::remove_unix_socket_later`: removes a socket file, and only a
//! socket file.

use std::path::PathBuf;

use grpc_compio::rt;

/// A path of its own under the temp directory.
fn temp_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("grpc-compio-{name}-{}", std::process::id()))
}

/// A socket file is removed at once.
#[test]
fn a_socket_file_is_removed() {
    rt::test(|| async {
        let path = temp_path("remove-later.sock");
        let _ = std::fs::remove_file(&path);
        let listener = rt::UnixListener::bind(&path).await.unwrap();
        assert!(path.exists());
        rt::remove_unix_socket_later(&path);
        assert!(!path.exists());
        drop(listener);
    });
}

/// A file that isn't a socket is left alone, and a missing one is no
/// error.
#[test]
fn other_files_are_left_alone() {
    rt::test(|| async {
        let path = temp_path("remove-later.txt");
        std::fs::write(&path, "not a socket").unwrap();
        rt::remove_unix_socket_later(&path);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "not a socket");
        std::fs::remove_file(&path).unwrap();
        rt::remove_unix_socket_later(&path);
        assert!(!path.exists());
    });
}

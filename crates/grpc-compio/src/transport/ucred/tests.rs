use std::os::unix::fs::MetadataExt;

#[test]
fn a_socket_pair_shows_this_process() {
    let (ours, _theirs) = std::os::unix::net::UnixStream::pair().unwrap();
    let cred = super::of(&ours).unwrap();
    let me = std::fs::metadata("/proc/self").unwrap();
    assert_eq!(cred.uid(), me.uid());
    assert_eq!(cred.gid(), me.gid());
    assert_eq!(cred.pid(), Some(std::process::id() as i32));
}

#[test]
fn a_file_that_is_not_a_socket_shows_nothing() {
    let file = std::fs::File::open("/proc/self/stat").unwrap();
    assert_eq!(super::of(&file), None);
}

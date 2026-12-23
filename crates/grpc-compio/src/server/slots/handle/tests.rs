use super::*;
use crate::Status;

/// Everyone who asks gets the error with its kind and message.
#[test]
fn errors_are_copied_as_they_are() {
    let addr = SocketAddr::from(([127, 0, 0, 1], 80));
    let in_use = || io::Error::from_raw_os_error(98);
    let errors = [
        Error::Bind {
            addr,
            source: in_use(),
        },
        Error::Accept(in_use()),
        Error::Io(io::Error::other("the shard is lost")),
        Error::InvalidUri("a b".to_owned()),
        Error::Connect(Status::unavailable("away")),
        Error::Config("no".to_owned()),
    ];
    for error in &errors {
        assert_eq!(copy(error).to_string(), error.to_string());
        assert_eq!(format!("{:?}", copy(error)), format!("{error:?}"));
    }
}

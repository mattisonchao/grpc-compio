use super::*;
use crate::Status;

fn set(count: usize) -> Set {
    let names = (0..count).map(|slot| format!("api-{slot}")).collect();
    Set::new(names, 1, false)
}

#[test]
fn slots_are_listed_by_name() {
    let set = set(3);
    assert_eq!(set.list(&[1]), "slot api-1");
    assert_eq!(set.list(&[0, 2]), "slots api-0, api-2");
}

/// Any slot may be asked to warn: it says nothing that can fail, whichever
/// slots are late, or none.
#[test]
fn warning_works_in_every_phase() {
    let set = set(2);
    for slot in 0..2 {
        set.warn(slot, WARN_EVERY);
    }
    set.change(|state| state.phases[0] = Phase::Made(Vec::new()));
    set.warn(0, WARN_EVERY);
    set.change(|state| state.phases[1] = Phase::Registered);
    set.warn(0, WARN_EVERY);
}

/// Slots whose thread never started, and those after them, have ended.
#[test]
fn slots_that_never_started_have_ended() {
    let set = set(3);
    set.not_started(1, Error::Config("no thread".to_owned()));
    let state = set.lock();
    assert!(matches!(state.phases[0], Phase::Making));
    assert!(matches!(state.phases[1..], [Phase::Ended, Phase::Ended]));
    assert_eq!(state.stop, Some(Stop::Failed));
}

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

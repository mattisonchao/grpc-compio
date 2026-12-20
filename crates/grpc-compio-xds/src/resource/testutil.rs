//! Builders shared by the resource tests.

use prost::Message;

pub(crate) fn any<M: Message>(type_name: &str, m: &M) -> prost_types::Any {
    prost_types::Any {
        type_url: format!("type.googleapis.com/{type_name}"),
        value: m.encode_to_vec(),
    }
}

pub(crate) fn dur(secs: i64, nanos: i32) -> prost_types::Duration {
    prost_types::Duration {
        seconds: secs,
        nanos,
    }
}

/// The message of a rejected resource or config; panics if it was accepted.
pub(crate) fn err_msg<T: std::fmt::Debug>(r: super::VResult<T>) -> String {
    r.unwrap_err().message().to_owned()
}

/// Checks that each case of a table is rejected with an error containing
/// its `want`.
pub(crate) fn expect_errors<T: std::fmt::Debug>(cases: Vec<(&str, super::VResult<T>, &str)>) {
    for (what, r, want) in cases {
        match r {
            Ok(v) => panic!("{what}: accepted as {v:?}, want an error with {want:?}"),
            Err(e) => assert!(e.message().contains(want), "{what}: got {e}, want {want:?}"),
        }
    }
}

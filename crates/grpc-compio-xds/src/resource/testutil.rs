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

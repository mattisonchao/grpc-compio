//! HTTP/3 steering connection IDs: the reuseport model agrees with the
//! connection-ID codec and with each slot's validation.
//!
//! Input: byte 0 is the socket count; the rest is a UDP payload, also read
//! as a connection ID.

#![no_main]

use grpc_compio::fuzzing::cid::{CID_LEN, NO_SLOT, decode, encode, select, socket_for, validate};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((&sockets, payload)) = data.split_first() else {
        return;
    };
    let sockets = u32::from(sockets);
    let index = select(payload);
    assert_eq!(socket_for(payload, sockets), (index < sockets).then_some(index));
    assert!(index == NO_SLOT || index <= u32::from(u16::MAX));

    let id = &payload[..payload.len().min(20)];
    let slot = decode(id);
    if let Some(slot) = slot {
        assert_eq!(id.len(), CID_LEN);
        assert_eq!(encode(slot, id[3..].try_into().unwrap()), id);
        // A short header carrying this ID goes to its slot.
        let mut short = vec![0x40];
        short.extend_from_slice(id);
        assert_eq!(select(&short), u32::from(slot));
    }
    let probe = u16::from_le_bytes([payload.first().copied().unwrap_or(0), sockets as u8]);
    for c in [probe, slot.unwrap_or(0)] {
        assert_eq!(validate(c, id), slot == Some(c), "slot {c}, id {id:?}");
    }
});

use super::*;

/// A short-header datagram (1-RTT) to `dcid`.
fn short(dcid: &[u8]) -> Vec<u8> {
    let mut datagram = vec![0x40];
    datagram.extend_from_slice(dcid);
    datagram.extend_from_slice(&[0xaa; 24]);
    datagram
}

/// A long-header datagram (an Initial) to `dcid`.
fn long(dcid: &[u8]) -> Vec<u8> {
    let mut datagram = vec![0xc0, 0, 0, 0, 1, dcid.len() as u8];
    datagram.extend_from_slice(dcid);
    datagram.push(8);
    datagram.extend_from_slice(&[0x11; 8]);
    datagram.extend_from_slice(&[0xbb; 40]);
    datagram
}

#[test]
fn the_first_byte_is_the_marker_and_the_length() {
    assert_eq!(FIRST_BYTE, 0x47);
    assert_eq!(FIRST_BYTE >> 5, 0b010);
    assert_eq!(usize::from(FIRST_BYTE & 0x1f), CID_LEN - 1);
}

#[test]
fn encode_and_decode_round_trip() {
    for core in [0, 1, 7, 255, 256, 4095, u16::MAX] {
        let cid = encode(core, [1, 2, 3, 4, 5]);
        assert_eq!(cid[0], FIRST_BYTE);
        assert_eq!(&cid[1..3], &core.to_be_bytes());
        assert_eq!(&cid[3..], &[1, 2, 3, 4, 5]);
        assert_eq!(decode(&cid), Some(core));
    }
}

#[test]
fn other_ids_name_no_core() {
    let mut cid = encode(3, [0; 5]);
    cid[0] = 0x07; // another marker
    assert_eq!(decode(&cid), None);
    cid[0] = 0x48; // the marker with another length
    assert_eq!(decode(&cid), None);
    assert_eq!(decode(&encode(3, [0; 5])[..7]), None);
    let mut longer = encode(3, [0; 5]).to_vec();
    longer.push(0);
    assert_eq!(decode(&longer), None);
    assert_eq!(decode(&[]), None);
}

#[test]
fn select_reads_short_headers() {
    assert_eq!(select(&short(&encode(5, [9; 5]))), 5);
    assert_eq!(select(&short(&encode(300, [9; 5]))), 300);
    assert_eq!(select(&short(&[0x13; 8])), NO_CORE);
}

#[test]
fn select_reads_long_headers() {
    assert_eq!(select(&long(&encode(2, [7; 5]))), 2);
    // A generic client's random Initial DCID, usually 8 bytes or more.
    assert_eq!(select(&long(&[0x13; 8])), NO_CORE);
    assert_eq!(select(&long(&[0x47; 12])), NO_CORE, "not 8 bytes");
    assert_eq!(select(&long(&[])), NO_CORE);
}

#[test]
fn short_and_truncated_datagrams_name_no_core() {
    assert_eq!(select(&[]), NO_CORE);
    let datagram = short(&encode(1, [0; 5]));
    for len in 0..=CID_LEN {
        assert_eq!(
            select(&datagram[..len]),
            NO_CORE,
            "short header cut at {len}"
        );
    }
    assert_eq!(select(&datagram[..CID_LEN + 1]), 1);
    let datagram = long(&encode(1, [0; 5]));
    for len in 0..LONG_DCID_LEN_AT + 1 + CID_LEN {
        assert_eq!(
            select(&datagram[..len]),
            NO_CORE,
            "long header cut at {len}"
        );
    }
    assert_eq!(select(&datagram[..LONG_DCID_LEN_AT + 1 + CID_LEN]), 1);
}

#[test]
fn the_kernel_hashes_cores_out_of_range() {
    let datagram = short(&encode(4, [0; 5]));
    assert_eq!(socket_for(&datagram, 8), Some(4));
    assert_eq!(socket_for(&datagram, 5), Some(4));
    assert_eq!(socket_for(&datagram, 4), None);
    assert_eq!(socket_for(&short(&[0; 8]), 8), None);
}

#[test]
fn a_core_issues_its_own_ids_and_accepts_only_them() {
    let mut cids = CoreCids::new(6);
    assert_eq!(cids.cid_len(), CID_LEN);
    let first = cids.generate_cid();
    let second = cids.generate_cid();
    assert_eq!(decode(&first), Some(6));
    assert_eq!(decode(&second), Some(6));
    assert_ne!(first, second, "the rest is random");
    assert!(cids.validate(&first).is_ok());
    assert!(
        cids.validate(&ConnectionId::new(&encode(5, [0; 5])))
            .is_err()
    );
    assert!(cids.validate(&ConnectionId::new(&[0; 8])).is_err());
}

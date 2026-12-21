use super::*;

#[test]
fn server_frames_carry_the_side_bit() {
    let client = Counter::new(Side::Client, 5);
    let server = Counter::new(Side::Server, 5);
    assert_eq!(client.value().unwrap(), &[0; 12]);
    assert_eq!(
        server.value().unwrap(),
        &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x80]
    );
}

#[test]
fn counts_little_endian_with_carry() {
    let mut counter = Counter::new(Side::Server, 5);
    counter.set(0xff);
    counter.advance().unwrap();
    assert_eq!(
        counter.value().unwrap(),
        &[0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x80]
    );
}

#[test]
fn running_out_is_an_error_that_stays() {
    let mut counter = Counter::new(Side::Client, 5);
    counter.set((1 << 40) - 2);
    counter.advance().unwrap();
    assert_eq!(counter.value().unwrap()[..5], [0xff; 5]);
    assert_eq!(counter.advance(), Err(RecordError::CounterOverflow));
    assert_eq!(counter.value(), Err(RecordError::CounterOverflow));

    let mut counter = Counter::new(Side::Server, 8);
    counter.set(u64::MAX);
    assert_eq!(counter.advance(), Err(RecordError::CounterOverflow));
    // The side bit and the bytes above the counting ones never change.
    assert!(counter.value.ends_with(&[0, 0, 0x80]));
}

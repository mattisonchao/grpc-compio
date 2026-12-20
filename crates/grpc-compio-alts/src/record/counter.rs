//! A direction's frame counter, which is also its GCM nonce.

use super::error::RecordError;
use super::protocol::Side;

/// The nonce, and counter, length.
pub(super) const NONCE_LEN: usize = 12;

/// Counts one direction's frames. The low `counter_bytes` bytes count, little
/// endian; the last byte's top bit marks frames the server sends.
#[derive(Debug)]
pub(super) struct Counter {
    value: [u8; NONCE_LEN],
    counter_bytes: usize,
    /// The last value was used: every later frame fails.
    exhausted: bool,
}

impl Counter {
    /// A counter at zero for frames `sender` sends.
    pub(super) fn new(sender: Side, counter_bytes: usize) -> Self {
        let mut value = [0; NONCE_LEN];
        if sender == Side::Server {
            value[NONCE_LEN - 1] = 0x80;
        }
        Counter {
            value,
            counter_bytes,
            exhausted: false,
        }
    }

    /// The value the next frame uses.
    pub(super) fn value(&self) -> Result<&[u8; NONCE_LEN], RecordError> {
        if self.exhausted {
            return Err(RecordError::CounterOverflow);
        }
        Ok(&self.value)
    }

    /// Moves past a used value. Running out is an error, and the counter
    /// stays exhausted.
    pub(super) fn advance(&mut self) -> Result<(), RecordError> {
        for byte in &mut self.value[..self.counter_bytes] {
            *byte = byte.wrapping_add(1);
            if *byte != 0 {
                return Ok(());
            }
        }
        self.exhausted = true;
        Err(RecordError::CounterOverflow)
    }

    /// Sets the counting bytes to `frames`, for tests near the limits.
    #[cfg(test)]
    pub(super) fn set(&mut self, frames: u64) {
        let bytes = frames.to_le_bytes();
        assert!(
            self.counter_bytes == 8 || frames >> (8 * self.counter_bytes) == 0,
            "{frames} doesn't fit in {} counter bytes",
            self.counter_bytes
        );
        self.value[..self.counter_bytes].copy_from_slice(&bytes[..self.counter_bytes]);
    }
}

#[cfg(test)]
mod tests {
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
}

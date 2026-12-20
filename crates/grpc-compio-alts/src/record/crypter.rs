//! AES-128-GCM for one direction, with the rekeying variant's key
//! derivation and nonce mask.

use ring::aead;
use ring::hmac;

use super::counter::NONCE_LEN;
use super::error::RecordError;
use super::protocol::RecordProtocol;

/// An AES-128 key's length.
const AES_KEY_LEN: usize = 16;
/// The rekeying variant's key-derivation key, at the start of its key data.
const KDF_KEY_LEN: usize = 32;
/// The counter bytes a rekeying key is derived from: bytes 2..8, which
/// change every 2^16 frames.
const KDF_COUNTER: std::ops::Range<usize> = 2..8;

/// Seals or opens one direction's frames.
pub(super) struct Crypter {
    /// The AES key: fixed, or derived from the counter when rekeying.
    key: aead::LessSafeKey,
    rekeying: Option<Rekeying>,
}

/// The rekeying variant's key derivation and nonce mask.
struct Rekeying {
    kdf_key: hmac::Key,
    nonce_mask: [u8; NONCE_LEN],
    /// The counter bytes `key` was derived from.
    derived_from: [u8; 6],
}

impl Crypter {
    /// A crypter for `protocol`, from key data at least
    /// [`RecordProtocol::key_len`] bytes long (only that prefix is used).
    pub(super) fn new(protocol: RecordProtocol, key_data: &[u8]) -> Self {
        match protocol {
            RecordProtocol::Aes128Gcm => Crypter {
                key: aes_key(&key_data[..AES_KEY_LEN]),
                rekeying: None,
            },
            RecordProtocol::Aes128GcmRekey => {
                let kdf_key = hmac::Key::new(hmac::HMAC_SHA256, &key_data[..KDF_KEY_LEN]);
                let mut nonce_mask = [0; NONCE_LEN];
                nonce_mask.copy_from_slice(&key_data[KDF_KEY_LEN..KDF_KEY_LEN + NONCE_LEN]);
                let derived_from = [0; 6];
                Crypter {
                    key: derive(&kdf_key, &derived_from),
                    rekeying: Some(Rekeying {
                        kdf_key,
                        nonce_mask,
                        derived_from,
                    }),
                }
            }
        }
    }

    /// The nonce for the frame numbered `counter`, deriving a new key first
    /// when rekeying and the counter's key-derivation bytes moved.
    fn prepare(&mut self, counter: &[u8; NONCE_LEN]) -> aead::Nonce {
        let Some(rekeying) = &mut self.rekeying else {
            return aead::Nonce::assume_unique_for_key(*counter);
        };
        if counter[KDF_COUNTER] != rekeying.derived_from {
            rekeying.derived_from.copy_from_slice(&counter[KDF_COUNTER]);
            self.key = derive(&rekeying.kdf_key, &rekeying.derived_from);
        }
        let mut nonce = *counter;
        for (byte, mask) in nonce.iter_mut().zip(rekeying.nonce_mask) {
            *byte ^= mask;
        }
        aead::Nonce::assume_unique_for_key(nonce)
    }

    /// Encrypts `in_out` in place as frame `counter`, returning the tag.
    pub(super) fn seal(&mut self, counter: &[u8; NONCE_LEN], in_out: &mut [u8]) -> aead::Tag {
        let nonce = self.prepare(counter);
        self.key
            .seal_in_place_separate_tag(nonce, aead::Aad::empty(), in_out)
            .expect("a frame is far below AES-GCM's message limit")
    }

    /// Decrypts and authenticates `in_out` (ciphertext then tag) in place as
    /// frame `counter`, returning the plaintext's length.
    pub(super) fn open(
        &mut self,
        counter: &[u8; NONCE_LEN],
        in_out: &mut [u8],
    ) -> Result<usize, RecordError> {
        let nonce = self.prepare(counter);
        self.key
            .open_in_place(nonce, aead::Aad::empty(), in_out)
            .map(|plaintext| plaintext.len())
            .map_err(|_| RecordError::Authentication)
    }
}

/// The AES-128 key for a rekeying frame: the first 16 bytes of
/// HMAC-SHA256(kdf_key, counter bytes 2..8 || 0x01).
fn derive(kdf_key: &hmac::Key, counter_bytes: &[u8; 6]) -> aead::LessSafeKey {
    let mut input = [0x01; 7];
    input[..6].copy_from_slice(counter_bytes);
    let tag = hmac::sign(kdf_key, &input);
    aes_key(&tag.as_ref()[..AES_KEY_LEN])
}

fn aes_key(key: &[u8]) -> aead::LessSafeKey {
    aead::LessSafeKey::new(
        aead::UnboundKey::new(&aead::AES_128_GCM, key).expect("an AES-128 key is 16 bytes"),
    )
}

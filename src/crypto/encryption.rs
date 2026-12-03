use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};
use rand::rngs::OsRng;
use rand::RngCore;

use crate::crypto::keys::SessionKeys;
use crate::error::{DropshipError, Result};

/// Stateful AEAD cipher for an authenticated, encrypted peer session.
/// Every frame uses a unique monotonic sequence number in both the 96-bit nonce and AAD,
/// preventing tampering, replay, and frame reordering.
pub struct SessionCipher {
    send_cipher: ChaCha20Poly1305,
    recv_cipher: ChaCha20Poly1305,
    send_dir: u8,
    recv_dir: u8,
    send_seq: u64,
    recv_seq: u64,
}

impl SessionCipher {
    pub fn new(keys: &SessionKeys) -> Self {
        let send_cipher = ChaCha20Poly1305::new((&keys.send_key).into());
        let recv_cipher = ChaCha20Poly1305::new((&keys.recv_key).into());
        let (send_dir, recv_dir) = if keys.is_initiator {
            (0x01, 0x02)
        } else {
            (0x02, 0x01)
        };
        Self {
            send_cipher,
            recv_cipher,
            send_dir,
            recv_dir,
            send_seq: 0,
            recv_seq: 0,
        }
    }

    pub fn seal_frame(&mut self, plaintext: &[u8]) -> Result<Vec<u8>> {
        let seq = self.send_seq;
        self.send_seq = self
            .send_seq
            .checked_add(1)
            .ok_or_else(|| DropshipError::Crypto("send nonce sequence exhausted".to_owned()))?;

        let nonce_bytes = build_nonce(self.send_dir, seq);
        let aad = build_aad(self.send_dir, seq);
        let nonce = Nonce::from_slice(&nonce_bytes);

        self.send_cipher
            .encrypt(
                nonce,
                Payload {
                    msg: plaintext,
                    aad: &aad,
                },
            )
            .map_err(|_| DropshipError::Crypto("frame encryption failed".to_owned()))
    }

    pub fn open_frame(&mut self, ciphertext: &[u8]) -> Result<Vec<u8>> {
        let seq = self.recv_seq;
        let nonce_bytes = build_nonce(self.recv_dir, seq);
        let aad = build_aad(self.recv_dir, seq);
        let nonce = Nonce::from_slice(&nonce_bytes);

        let plaintext = self
            .recv_cipher
            .decrypt(
                nonce,
                Payload {
                    msg: ciphertext,
                    aad: &aad,
                },
            )
            .map_err(|_| {
                DropshipError::Crypto(
                    "frame authentication failed (tampered, replayed, or out-of-order)".to_owned(),
                )
            })?;

        self.recv_seq = self
            .recv_seq
            .checked_add(1)
            .ok_or_else(|| DropshipError::Crypto("recv nonce sequence exhausted".to_owned()))?;

        Ok(plaintext)
    }
}

fn build_nonce(direction: u8, seq: u64) -> [u8; 12] {
    let mut nonce = [0u8; 12];
    nonce[0] = direction;
    nonce[4..12].copy_from_slice(&seq.to_be_bytes());
    nonce
}

fn build_aad(direction: u8, seq: u64) -> [u8; 9] {
    let mut aad = [0u8; 9];
    aad[0] = direction;
    aad[1..9].copy_from_slice(&seq.to_be_bytes());
    aad
}

/// Encrypts a standalone chunk bound to `(transfer_id, chunk_id)` via AEAD AAD.
/// Prepends the 12-byte random nonce to the ciphertext.
pub fn encrypt_chunk(
    key: &[u8; 32],
    transfer_id: &str,
    chunk_id: u64,
    plaintext: &[u8],
) -> Result<Vec<u8>> {
    let cipher = ChaCha20Poly1305::new(key.into());
    let mut nonce_bytes = [0u8; 12];
    OsRng.fill_bytes(&mut nonce_bytes);
    let nonce = Nonce::from_slice(&nonce_bytes);
    let aad = chunk_aad(transfer_id, chunk_id);

    let ct = cipher
        .encrypt(
            nonce,
            Payload {
                msg: plaintext,
                aad: &aad,
            },
        )
        .map_err(|_| DropshipError::Crypto("chunk encryption failed".to_owned()))?;

    let mut out = Vec::with_capacity(12 + ct.len());
    out.extend_from_slice(&nonce_bytes);
    out.extend_from_slice(&ct);
    Ok(out)
}

/// Decrypts and authenticates a chunk sealed with [`encrypt_chunk`].
pub fn decrypt_chunk(
    key: &[u8; 32],
    transfer_id: &str,
    chunk_id: u64,
    ciphertext: &[u8],
) -> Result<Vec<u8>> {
    if ciphertext.len() < 12 + 16 {
        return Err(DropshipError::Crypto(
            "ciphertext too short for nonce and authentication tag".to_owned(),
        ));
    }
    let (nonce_bytes, ct) = ciphertext.split_at(12);
    let cipher = ChaCha20Poly1305::new(key.into());
    let nonce = Nonce::from_slice(nonce_bytes);
    let aad = chunk_aad(transfer_id, chunk_id);

    cipher
        .decrypt(
            nonce,
            Payload {
                msg: ct,
                aad: &aad,
            },
        )
        .map_err(|_| {
            DropshipError::Crypto("chunk authentication failed (tampered or wrong chunk context)".to_owned())
        })
}

fn chunk_aad(transfer_id: &str, chunk_id: u64) -> Vec<u8> {
    let mut aad = Vec::with_capacity(16 + transfer_id.len() + 8);
    aad.extend_from_slice(b"dropship-chunk:");
    aad.extend_from_slice(transfer_id.as_bytes());
    aad.push(b':');
    aad.extend_from_slice(&chunk_id.to_be_bytes());
    aad
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::keys::EphemeralKeyPair;

    #[test]
    fn session_cipher_roundtrip_and_tamper_rejection() {
        let alice = EphemeralKeyPair::generate();
        let bob = EphemeralKeyPair::generate();
        let alice_pub = alice.public_key_bytes();
        let bob_pub = bob.public_key_bytes();

        let alice_keys = alice.derive_session_keys(bob_pub, true, b"tx").unwrap();
        let bob_keys = bob.derive_session_keys(alice_pub, false, b"tx").unwrap();

        let mut alice_cipher = SessionCipher::new(&alice_keys);
        let mut bob_cipher = SessionCipher::new(&bob_keys);

        let ct1 = alice_cipher.seal_frame(b"hello chunk 0").unwrap();
        let ct2 = alice_cipher.seal_frame(b"hello chunk 1").unwrap();

        // Replaying / reordering ct2 before ct1 fails.
        assert!(bob_cipher.open_frame(&ct2).is_err());

        // Normal order succeeds.
        assert_eq!(bob_cipher.open_frame(&ct1).unwrap(), b"hello chunk 0");
        assert_eq!(bob_cipher.open_frame(&ct2).unwrap(), b"hello chunk 1");

        // Replaying ct1 fails.
        assert!(bob_cipher.open_frame(&ct1).is_err());

        // Tampered ciphertext fails.
        let mut ct3 = alice_cipher.seal_frame(b"secret").unwrap();
        ct3[0] ^= 0xff;
        assert!(bob_cipher.open_frame(&ct3).is_err());
    }

    #[test]
    fn chunk_encryption_binds_transfer_and_chunk_id() {
        let key = [7u8; 32];
        let ct = encrypt_chunk(&key, "tx-1", 4, b"payload").unwrap();

        assert_eq!(decrypt_chunk(&key, "tx-1", 4, &ct).unwrap(), b"payload");
        assert!(decrypt_chunk(&key, "tx-1", 5, &ct).is_err());
        assert!(decrypt_chunk(&key, "tx-2", 4, &ct).is_err());

        let mut tampered = ct.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 1;
        assert!(decrypt_chunk(&key, "tx-1", 4, &tampered).is_err());
    }
}

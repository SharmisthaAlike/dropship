use std::path::Path;

use hkdf::Hkdf;
use rand::rngs::OsRng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use x25519_dalek::{EphemeralSecret, PublicKey, StaticSecret};

use crate::error::{DropshipError, Result};

/// Persistent peer identity stored locally (e.g. ~/.dropship/identity.json).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerIdentity {
    pub peer_id: String,
    pub peer_name: String,
    pub public_key: [u8; 32],
    pub secret_key: [u8; 32],
}

impl PeerIdentity {
    /// Generates a new random peer identity with the given display name.
    pub fn generate(peer_name: impl Into<String>) -> Self {
        let secret = StaticSecret::random_from_rng(OsRng);
        let public = PublicKey::from(&secret);
        let public_bytes = public.to_bytes();
        let peer_id = derive_peer_id(&public_bytes);
        Self {
            peer_id,
            peer_name: peer_name.into(),
            public_key: public_bytes,
            secret_key: secret.to_bytes(),
        }
    }

    /// Loads an identity from `path`, or creates and persists a new one if missing.
    pub async fn load_or_create(path: &Path, default_name: Option<&str>) -> Result<Self> {
        if tokio::fs::try_exists(path).await? {
            let bytes = tokio::fs::read(path).await?;
            let mut identity: Self = serde_json::from_slice(&bytes)?;
            if let Some(name) = default_name {
                if identity.peer_name != name {
                    identity.peer_name = name.to_owned();
                    identity.save(path).await?;
                }
            }
            return Ok(identity);
        }

        let name = default_name
            .map(ToOwned::to_owned)
            .unwrap_or_else(default_peer_name);
        let identity = Self::generate(name);
        identity.save(path).await?;
        Ok(identity)
    }

    async fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let data = serde_json::to_vec_pretty(self)?;
        tokio::fs::write(path, data).await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let perms = std::fs::Permissions::from_mode(0o600);
            tokio::fs::set_permissions(path, perms).await?;
        }
        Ok(())
    }
}

pub fn default_peer_name() -> String {
    hostname::get()
        .ok()
        .and_then(|s| s.into_string().ok())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "dropship-peer".to_owned())
}

fn derive_peer_id(public_key: &[u8; 32]) -> String {
    let digest = Sha256::digest(public_key);
    hex::encode(&digest[..16])
}

/// Ephemeral X25519 key pair used for per-session forward secrecy.
pub struct EphemeralKeyPair {
    secret: EphemeralSecret,
    public: PublicKey,
}

impl EphemeralKeyPair {
    pub fn generate() -> Self {
        let secret = EphemeralSecret::random_from_rng(OsRng);
        let public = PublicKey::from(&secret);
        Self { secret, public }
    }

    pub fn public_key_bytes(&self) -> [u8; 32] {
        self.public.to_bytes()
    }

    /// Performs X25519 key agreement and derives directional AEAD session keys via HKDF-SHA256.
    pub fn derive_session_keys(
        self,
        peer_public_bytes: [u8; 32],
        is_initiator: bool,
        transcript_context: &[u8],
    ) -> Result<SessionKeys> {
        let peer_public = PublicKey::from(peer_public_bytes);
        let shared = self.secret.diffie_hellman(&peer_public);
        let shared_bytes = shared.as_bytes();

        // Reject all-zero shared secrets (low-order / invalid curve points).
        if shared_bytes.iter().all(|&b| b == 0) {
            return Err(DropshipError::Crypto(
                "invalid peer key: all-zero Diffie-Hellman output".to_owned(),
            ));
        }

        // Bind both ephemeral public keys in canonical order into the HKDF salt/info.
        let local_bytes = self.public.to_bytes();
        let (first, second) = if is_initiator {
            (&local_bytes, &peer_public_bytes)
        } else {
            (&peer_public_bytes, &local_bytes)
        };

        let mut info = Vec::with_capacity(64 + transcript_context.len() + 16);
        info.extend_from_slice(b"dropship-session-v1");
        info.extend_from_slice(first);
        info.extend_from_slice(second);
        info.extend_from_slice(transcript_context);

        let hk = Hkdf::<Sha256>::new(Some(b"dropship-x25519-hkdf-sha256"), shared_bytes);
        let mut okm = [0u8; 96];
        hk.expand(&info, &mut okm)
            .map_err(|e| DropshipError::Crypto(format!("HKDF expansion failed: {e}")))?;

        let mut i2r_key = [0u8; 32];
        let mut r2i_key = [0u8; 32];
        let mut chunk_key = [0u8; 32];
        i2r_key.copy_from_slice(&okm[0..32]);
        r2i_key.copy_from_slice(&okm[32..64]);
        chunk_key.copy_from_slice(&okm[64..96]);

        let (send_key, recv_key) = if is_initiator {
            (i2r_key, r2i_key)
        } else {
            (r2i_key, i2r_key)
        };

        Ok(SessionKeys {
            send_key,
            recv_key,
            chunk_key,
            is_initiator,
        })
    }
}

/// Directional symmetric session keys derived from X25519 + HKDF-SHA256.
#[derive(Debug, Clone)]
pub struct SessionKeys {
    pub send_key: [u8; 32],
    pub recv_key: [u8; 32],
    pub chunk_key: [u8; 32],
    pub is_initiator: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ephemeral_key_exchange_derives_matching_directional_keys() {
        let alice = EphemeralKeyPair::generate();
        let bob = EphemeralKeyPair::generate();

        let alice_pub = alice.public_key_bytes();
        let bob_pub = bob.public_key_bytes();

        let alice_keys = alice.derive_session_keys(bob_pub, true, b"ctx").unwrap();
        let bob_keys = bob.derive_session_keys(alice_pub, false, b"ctx").unwrap();

        assert_eq!(alice_keys.send_key, bob_keys.recv_key);
        assert_eq!(alice_keys.recv_key, bob_keys.send_key);
        assert_eq!(alice_keys.chunk_key, bob_keys.chunk_key);
        assert_ne!(alice_keys.send_key, alice_keys.recv_key);
    }

    #[test]
    fn rejects_all_zero_low_order_public_key() {
        let alice = EphemeralKeyPair::generate();
        let err = alice
            .derive_session_keys([0u8; 32], true, b"ctx")
            .unwrap_err();
        assert!(err.to_string().contains("all-zero"));
    }
}

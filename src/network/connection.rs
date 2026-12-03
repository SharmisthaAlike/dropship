use std::net::SocketAddr;
use std::time::Duration;

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;

use crate::crypto::{EphemeralKeyPair, PeerIdentity, SessionKeys};
use crate::error::{DropshipError, Result};
use crate::protocol::{
    decode_message, encode_message, read_message, write_message, Hello, KeyExchange, Message,
    ProtocolVersion, MAX_FRAME_SIZE,
};

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub max_retries: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(30),
            max_retries: 5,
            initial_backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(5),
        }
    }
}

impl RetryPolicy {
    pub fn backoff_for_attempt(&self, attempt: u32) -> Duration {
        let shift = attempt.min(16);
        let scaled = self.initial_backoff.saturating_mul(1u32 << shift);
        scaled.min(self.max_backoff)
    }
}

/// Half-duplex authenticated reader for an encrypted peer connection.
pub struct EncryptedReader {
    reader: OwnedReadHalf,
    cipher: ChaCha20Poly1305,
    direction: u8,
    seq: u64,
    io_timeout: Duration,
}

/// Half-duplex authenticated writer for an encrypted peer connection.
pub struct EncryptedWriter {
    writer: OwnedWriteHalf,
    cipher: ChaCha20Poly1305,
    direction: u8,
    seq: u64,
    io_timeout: Duration,
}

impl EncryptedReader {
    pub async fn read_message(&mut self) -> Result<Message> {
        let fut = async {
            let frame_len = self
                .reader
                .read_u32()
                .await
                .map_err(DropshipError::Io)? as usize;
            if frame_len == 0 || frame_len > MAX_FRAME_SIZE + 64 {
                return Err(DropshipError::Protocol(format!(
                    "invalid encrypted frame length: {frame_len}"
                )));
            }
            let mut ciphertext = vec![0u8; frame_len];
            self.reader
                .read_exact(&mut ciphertext)
                .await
                .map_err(DropshipError::Io)?;

            let seq = self.seq;
            let nonce_bytes = build_nonce(self.direction, seq);
            let aad = build_aad(self.direction, seq);
            let plaintext = self
                .cipher
                .decrypt(
                    Nonce::from_slice(&nonce_bytes),
                    Payload {
                        msg: &ciphertext,
                        aad: &aad,
                    },
                )
                .map_err(|_| {
                    DropshipError::Crypto(
                        "encrypted frame authentication failed (tampered or replayed)".to_owned(),
                    )
                })?;

            self.seq = self.seq.checked_add(1).ok_or_else(|| {
                DropshipError::Crypto("receive sequence counter overflow".to_owned())
            })?;

            decode_message(&plaintext).map_err(|e| DropshipError::Protocol(e.to_string()))
        };

        tokio::time::timeout(self.io_timeout, fut)
            .await
            .map_err(|_| DropshipError::Timeout("read timed out waiting for peer".to_owned()))?
    }
}

impl EncryptedWriter {
    pub async fn write_message(&mut self, message: &Message) -> Result<()> {
        let plaintext =
            encode_message(message).map_err(|e| DropshipError::Protocol(e.to_string()))?;

        let seq = self.seq;
        self.seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| DropshipError::Crypto("send sequence counter overflow".to_owned()))?;

        let nonce_bytes = build_nonce(self.direction, seq);
        let aad = build_aad(self.direction, seq);
        let ciphertext = self
            .cipher
            .encrypt(
                Nonce::from_slice(&nonce_bytes),
                Payload {
                    msg: &plaintext,
                    aad: &aad,
                },
            )
            .map_err(|_| DropshipError::Crypto("frame encryption failed".to_owned()))?;

        let fut = async {
            self.writer
                .write_u32(ciphertext.len() as u32)
                .await
                .map_err(DropshipError::Io)?;
            self.writer
                .write_all(&ciphertext)
                .await
                .map_err(DropshipError::Io)?;
            self.writer.flush().await.map_err(DropshipError::Io)?;
            Ok::<(), DropshipError>(())
        };

        tokio::time::timeout(self.io_timeout, fut)
            .await
            .map_err(|_| DropshipError::Timeout("write timed out sending to peer".to_owned()))?
    }
}

pub struct PeerConnection {
    pub remote_hello: Hello,
    pub remote_addr: SocketAddr,
    pub session_keys: SessionKeys,
    pub reader: EncryptedReader,
    pub writer: EncryptedWriter,
}

impl PeerConnection {
    /// Connects to `address` using `retry_policy` (exponential backoff) and performs
    /// the authenticated `Hello` + X25519 `KeyExchange` handshake.
    pub async fn connect(
        address: &str,
        identity: &PeerIdentity,
        retry_policy: &RetryPolicy,
    ) -> Result<Self> {
        let mut last_err: Option<DropshipError> = None;
        let max_attempts = retry_policy.max_retries.saturating_add(1);

        for attempt in 0..max_attempts {
            match Self::connect_once(address, identity, retry_policy).await {
                Ok(conn) => return Ok(conn),
                Err(err) => {
                    // Do not retry protocol version mismatches or security violations.
                    if matches!(
                        err,
                        DropshipError::UnsupportedVersion { .. } | DropshipError::Security(_)
                    ) {
                        return Err(err);
                    }
                    last_err = Some(err);
                    if attempt + 1 < max_attempts {
                        tokio::time::sleep(retry_policy.backoff_for_attempt(attempt)).await;
                    }
                }
            }
        }

        Err(DropshipError::ConnectionFailed {
            attempts: max_attempts,
            reason: last_err
                .map(|e| e.to_string())
                .unwrap_or_else(|| "unknown connection error".to_owned()),
        })
    }

    async fn connect_once(
        address: &str,
        identity: &PeerIdentity,
        retry_policy: &RetryPolicy,
    ) -> Result<Self> {
        let mut stream =
            tokio::time::timeout(retry_policy.connect_timeout, TcpStream::connect(address))
                .await
                .map_err(|_| {
                    DropshipError::Timeout(format!("connect to {address} timed out"))
                })??;
        let _ = stream.set_nodelay(true);
        let remote_addr = stream.peer_addr()?;

        let hello = Hello {
            protocol_version: ProtocolVersion::CURRENT,
            peer_id: identity.peer_id.clone(),
            peer_name: Some(identity.peer_name.clone()),
        };

        tokio::time::timeout(retry_policy.io_timeout, async {
            write_message(&mut stream, &Message::Hello(hello.clone()))
                .await
                .map_err(|e| DropshipError::Protocol(e.to_string()))?;

            let remote_hello = match read_message(&mut stream)
                .await
                .map_err(|e| DropshipError::Protocol(e.to_string()))?
            {
                Message::Hello(h) => h,
                other => {
                    return Err(DropshipError::Protocol(format!(
                        "expected Hello from peer, got {other:?}"
                    )))
                }
            };

            if !ProtocolVersion::CURRENT.is_compatible_with(remote_hello.protocol_version) {
                return Err(DropshipError::UnsupportedVersion {
                    major: remote_hello.protocol_version.major,
                    minor: remote_hello.protocol_version.minor,
                    expected_major: ProtocolVersion::CURRENT.major,
                });
            }

            let eph = EphemeralKeyPair::generate();
            let our_kex = KeyExchange {
                public_key: eph.public_key_bytes(),
                peer_id: identity.peer_id.clone(),
            };
            write_message(&mut stream, &Message::KeyExchange(our_kex))
                .await
                .map_err(|e| DropshipError::Protocol(e.to_string()))?;

            let peer_kex = match read_message(&mut stream)
                .await
                .map_err(|e| DropshipError::Protocol(e.to_string()))?
            {
                Message::KeyExchange(k) => k,
                other => {
                    return Err(DropshipError::Protocol(format!(
                        "expected KeyExchange from peer, got {other:?}"
                    )))
                }
            };

            let context = format!("{}:{}", identity.peer_id, remote_hello.peer_id);
            let keys = eph.derive_session_keys(peer_kex.public_key, true, context.as_bytes())?;
            Ok(Self::from_stream(
                stream,
                remote_hello,
                remote_addr,
                keys,
                retry_policy.io_timeout,
            ))
        })
        .await
        .map_err(|_| DropshipError::Timeout(format!("handshake with {address} timed out")))?
    }

    /// Accepts an incoming TCP stream and performs the responder side of the
    /// `Hello` + X25519 `KeyExchange` handshake.
    pub async fn accept(
        mut stream: TcpStream,
        identity: &PeerIdentity,
        io_timeout: Duration,
    ) -> Result<Self> {
        let _ = stream.set_nodelay(true);
        let remote_addr = stream.peer_addr()?;

        tokio::time::timeout(io_timeout, async {
            let remote_hello = match read_message(&mut stream)
                .await
                .map_err(|e| DropshipError::Protocol(e.to_string()))?
            {
                Message::Hello(h) => h,
                other => {
                    return Err(DropshipError::Protocol(format!(
                        "expected Hello from peer, got {other:?}"
                    )))
                }
            };

            if !ProtocolVersion::CURRENT.is_compatible_with(remote_hello.protocol_version) {
                return Err(DropshipError::UnsupportedVersion {
                    major: remote_hello.protocol_version.major,
                    minor: remote_hello.protocol_version.minor,
                    expected_major: ProtocolVersion::CURRENT.major,
                });
            }

            let hello = Hello {
                protocol_version: ProtocolVersion::CURRENT,
                peer_id: identity.peer_id.clone(),
                peer_name: Some(identity.peer_name.clone()),
            };
            write_message(&mut stream, &Message::Hello(hello))
                .await
                .map_err(|e| DropshipError::Protocol(e.to_string()))?;

            let peer_kex = match read_message(&mut stream)
                .await
                .map_err(|e| DropshipError::Protocol(e.to_string()))?
            {
                Message::KeyExchange(k) => k,
                other => {
                    return Err(DropshipError::Protocol(format!(
                        "expected KeyExchange from peer, got {other:?}"
                    )))
                }
            };

            let eph = EphemeralKeyPair::generate();
            let our_kex = KeyExchange {
                public_key: eph.public_key_bytes(),
                peer_id: identity.peer_id.clone(),
            };
            write_message(&mut stream, &Message::KeyExchange(our_kex))
                .await
                .map_err(|e| DropshipError::Protocol(e.to_string()))?;

            let context = format!("{}:{}", remote_hello.peer_id, identity.peer_id);
            let keys = eph.derive_session_keys(peer_kex.public_key, false, context.as_bytes())?;

            Ok(Self::from_stream(
                stream,
                remote_hello,
                remote_addr,
                keys,
                io_timeout,
            ))
        })
        .await
        .map_err(|_| DropshipError::Timeout("incoming handshake timed out".to_owned()))?
    }

    fn from_stream(
        stream: TcpStream,
        remote_hello: Hello,
        remote_addr: SocketAddr,
        keys: SessionKeys,
        io_timeout: Duration,
    ) -> Self {
        let (read_half, write_half) = stream.into_split();
        let (send_dir, recv_dir) = if keys.is_initiator {
            (0x01, 0x02)
        } else {
            (0x02, 0x01)
        };
        let reader = EncryptedReader {
            reader: read_half,
            cipher: ChaCha20Poly1305::new((&keys.recv_key).into()),
            direction: recv_dir,
            seq: 0,
            io_timeout,
        };
        let writer = EncryptedWriter {
            writer: write_half,
            cipher: ChaCha20Poly1305::new((&keys.send_key).into()),
            direction: send_dir,
            seq: 0,
            io_timeout,
        };
        Self {
            remote_hello,
            remote_addr,
            session_keys: keys,
            reader,
            writer,
        }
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

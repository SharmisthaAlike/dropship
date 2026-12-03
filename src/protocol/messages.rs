use std::path::{Component, Path};

use serde::{Deserialize, Serialize};

use crate::error::{DropshipError, Result};

pub const MAX_CHUNK_SIZE: u64 = 16 * 1024 * 1024;
pub const MAX_FILENAME_LEN: usize = 255;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProtocolVersion {
    pub major: u16,
    pub minor: u16,
}

impl ProtocolVersion {
    pub const CURRENT: Self = Self { major: 1, minor: 0 };

    /// Major version must match; minor versions within the same major are compatible.
    pub fn is_compatible_with(self, other: Self) -> bool {
        self.major == other.major
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Hello {
    pub protocol_version: ProtocolVersion,
    pub peer_id: String,
    #[serde(default)]
    pub peer_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct KeyExchange {
    pub public_key: [u8; 32],
    pub peer_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileInfo {
    pub transfer_id: String,
    pub filename: String,
    pub file_size: u64,
    pub chunk_size: u64,
    pub total_chunks: u64,
    pub file_hash: String,
}

impl FileInfo {
    /// Validates untrusted metadata received from a remote peer.
    pub fn validate(&self) -> Result<()> {
        validate_transfer_id(&self.transfer_id)?;
        sanitize_filename(&self.filename)?;

        if self.chunk_size == 0 || self.chunk_size > MAX_CHUNK_SIZE {
            return Err(DropshipError::Security(format!(
                "invalid chunk size: {} (must be 1..={})",
                self.chunk_size, MAX_CHUNK_SIZE
            )));
        }

        let expected_chunks = if self.file_size == 0 {
            0
        } else {
            self.file_size.div_ceil(self.chunk_size)
        };
        if self.total_chunks != expected_chunks {
            return Err(DropshipError::Security(format!(
                "total_chunks mismatch: got {}, expected {} for size {} and chunk_size {}",
                self.total_chunks, expected_chunks, self.file_size, self.chunk_size
            )));
        }

        validate_sha256_hex(&self.file_hash, "file_hash")?;
        Ok(())
    }

    /// Computes expected byte length of a given chunk ID.
    pub fn expected_chunk_len(&self, chunk_id: u64) -> Result<usize> {
        if chunk_id >= self.total_chunks {
            return Err(DropshipError::Security(format!(
                "chunk_id {chunk_id} out of range (total_chunks={})",
                self.total_chunks
            )));
        }
        let remaining = self.file_size.saturating_sub(chunk_id * self.chunk_size);
        Ok(remaining.min(self.chunk_size) as usize)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PullRequest {
    pub transfer_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ResumeState {
    pub transfer_id: String,
    pub completed_chunks: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChunkRequest {
    pub transfer_id: String,
    pub chunk_id: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChunkData {
    pub transfer_id: String,
    pub chunk_id: u64,
    pub chunk_hash: String,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChunkAck {
    pub transfer_id: String,
    pub chunk_id: u64,
    pub accepted: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TransferStatus {
    pub transfer_id: String,
    pub status: String,
    pub completed_chunks: u64,
    pub total_chunks: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TransferComplete {
    pub transfer_id: String,
    pub file_hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TransferError {
    pub transfer_id: String,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", content = "payload")]
pub enum Message {
    Hello(Hello),
    KeyExchange(KeyExchange),
    FileInfo(FileInfo),
    PullRequest(PullRequest),
    ResumeState(ResumeState),
    ChunkRequest(ChunkRequest),
    ChunkData(ChunkData),
    ChunkAck(ChunkAck),
    TransferStatus(TransferStatus),
    TransferComplete(TransferComplete),
    TransferError(TransferError),
    Ping(u64),
    Pong(u64),
}

/// Validates a transfer ID so it cannot contain path separators or traversal components.
pub fn validate_transfer_id(transfer_id: &str) -> Result<()> {
    if transfer_id.is_empty() || transfer_id.len() > 128 {
        return Err(DropshipError::Security(
            "transfer_id must be 1..=128 characters".to_owned(),
        ));
    }
    if !transfer_id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(DropshipError::Security(format!(
            "transfer_id contains invalid characters: {transfer_id}"
        )));
    }
    Ok(())
}

/// Validates and extracts a safe single-component filename, rejecting path traversal.
pub fn sanitize_filename(raw: &str) -> Result<String> {
    if raw.is_empty() || raw.len() > MAX_FILENAME_LEN {
        return Err(DropshipError::Security(
            "filename must be 1..=255 bytes".to_owned(),
        ));
    }
    if raw.contains('\0') || raw.contains('\\') || raw.contains('/') {
        return Err(DropshipError::Security(format!(
            "filename contains forbidden path separator or NUL byte: {raw:?}"
        )));
    }
    if raw.chars().any(|c| c.is_control()) {
        return Err(DropshipError::Security(
            "filename contains control characters".to_owned(),
        ));
    }

    let path = Path::new(raw);
    let mut components = path.components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(name)), None) => {
            let s = name.to_string_lossy();
            if s == "." || s == ".." || s.is_empty() {
                return Err(DropshipError::Security(format!(
                    "unsafe filename: {raw:?}"
                )));
            }
            Ok(s.into_owned())
        }
        _ => Err(DropshipError::Security(format!(
            "filename must be a single normal path component: {raw:?}"
        ))),
    }
}

/// Validates a 64-character hexadecimal SHA-256 digest string.
pub fn validate_sha256_hex(hash: &str, field: &str) -> Result<()> {
    if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(DropshipError::Security(format!(
            "invalid SHA-256 hex digest for {field}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_path_traversal_filenames() {
        for bad in [
            "../secret.txt",
            "../../some-important-file",
            "/etc/passwd",
            "sub/dir/file.txt",
            "foo\\bar.txt",
            ".",
            "..",
            "",
            "bad\0name.txt",
        ] {
            assert!(
                sanitize_filename(bad).is_err(),
                "expected {bad:?} to be rejected"
            );
        }
    }

    #[test]
    fn accepts_unicode_and_normal_filenames() {
        assert_eq!(sanitize_filename("hello.txt").unwrap(), "hello.txt");
        assert_eq!(sanitize_filename("résumé-日本語.pdf").unwrap(), "résumé-日本語.pdf");
    }

    #[test]
    fn validates_file_info_invariants() {
        let valid = FileInfo {
            transfer_id: "tx-123".to_owned(),
            filename: "movie.mp4".to_owned(),
            file_size: 10,
            chunk_size: 4,
            total_chunks: 3,
            file_hash: "a".repeat(64),
        };
        assert!(valid.validate().is_ok());
        assert_eq!(valid.expected_chunk_len(0).unwrap(), 4);
        assert_eq!(valid.expected_chunk_len(2).unwrap(), 2);

        let mut bad_chunks = valid.clone();
        bad_chunks.total_chunks = 99;
        assert!(bad_chunks.validate().is_err());

        let mut bad_tid = valid.clone();
        bad_tid.transfer_id = "../escape".to_owned();
        assert!(bad_tid.validate().is_err());
    }
}

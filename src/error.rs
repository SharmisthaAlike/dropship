use thiserror::Error;

/// Top-level error type for DropShip operations.
#[derive(Debug, Error)]
pub enum DropshipError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("unsupported protocol version {major}.{minor} (expected {expected_major}.x)")]
    UnsupportedVersion {
        major: u16,
        minor: u16,
        expected_major: u16,
    },

    #[error("cryptographic error: {0}")]
    Crypto(String),

    #[error("integrity verification failed: {0}")]
    Integrity(String),

    #[error("security violation: {0}")]
    Security(String),

    #[error("transfer error ({code}): {message}")]
    RemoteTransfer { code: String, message: String },

    #[error("transfer not found: {0}")]
    TransferNotFound(String),

    #[error("peer not found: {0}")]
    PeerNotFound(String),

    #[error("connection failed after {attempts} attempts: {reason}")]
    ConnectionFailed { attempts: u32, reason: String },

    #[error("operation timed out: {0}")]
    Timeout(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),
}

pub type Result<T> = std::result::Result<T, DropshipError>;

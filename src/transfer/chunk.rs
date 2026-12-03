use std::path::Path;

use sha2::{Digest, Sha256};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};

use crate::error::{DropshipError, Result};
use crate::protocol::{sanitize_filename, FileInfo};

pub const DEFAULT_CHUNK_SIZE: usize = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileChunk {
    pub id: u64,
    pub data: Vec<u8>,
    pub hash: String,
}

/// Streams a file into fixed-size chunks without loading the entire file into memory.
pub struct FileChunker {
    file: File,
    file_size: u64,
    chunk_size: usize,
    next_id: u64,
    file_hasher: Sha256,
    finished: bool,
}

impl FileChunker {
    pub async fn open(path: impl AsRef<Path>, chunk_size: usize) -> Result<Self> {
        if chunk_size == 0 {
            return Err(DropshipError::InvalidArgument(
                "chunk size must be greater than zero".to_owned(),
            ));
        }

        let file_size = tokio::fs::metadata(path.as_ref()).await?.len();
        let file = File::open(path.as_ref()).await?;

        Ok(Self {
            file,
            file_size,
            chunk_size,
            next_id: 0,
            file_hasher: Sha256::new(),
            finished: false,
        })
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    pub fn total_chunks(&self) -> u64 {
        if self.file_size == 0 {
            0
        } else {
            self.file_size.div_ceil(self.chunk_size as u64)
        }
    }

    pub fn file_hash(&self) -> Option<String> {
        self.finished
            .then(|| hex_digest(self.file_hasher.clone().finalize()))
    }

    pub async fn next_chunk(&mut self) -> Result<Option<FileChunk>> {
        if self.finished {
            return Ok(None);
        }

        let mut data = vec![0u8; self.chunk_size];
        let mut filled = 0;
        while filled < self.chunk_size {
            let bytes_read = self.file.read(&mut data[filled..]).await?;
            if bytes_read == 0 {
                break;
            }
            filled += bytes_read;
        }

        if filled == 0 {
            self.finished = true;
            return Ok(None);
        }

        data.truncate(filled);
        self.file_hasher.update(&data);

        let hash = sha256_hex(&data);
        let chunk = FileChunk {
            id: self.next_id,
            data,
            hash,
        };
        self.next_id += 1;
        Ok(Some(chunk))
    }
}

/// Computes SHA-256 hex digest of a byte slice.
pub fn sha256_hex(data: &[u8]) -> String {
    hex_digest(Sha256::digest(data))
}

fn hex_digest(digest: impl AsRef<[u8]>) -> String {
    hex::encode(digest)
}

/// Streams a file once to compute [`FileInfo`] and deterministic `transfer_id`.
/// Deterministic `transfer_id` ensures restarting an interrupted `send` targets the same manifest.
pub async fn build_file_info(path: impl AsRef<Path>, chunk_size: usize) -> Result<FileInfo> {
    let path = path.as_ref();
    let raw_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| DropshipError::InvalidArgument("invalid source filename".to_owned()))?;
    let filename = sanitize_filename(raw_name)?;

    let mut chunker = FileChunker::open(path, chunk_size).await?;
    let file_size = chunker.file_size();
    let total_chunks = chunker.total_chunks();

    while chunker.next_chunk().await?.is_some() {}
    let file_hash = chunker
        .file_hash()
        .ok_or_else(|| DropshipError::Integrity("failed to finalize file hash".to_owned()))?;

    let id_input = format!("{file_hash}:{filename}:{file_size}:{chunk_size}");
    let id_digest = Sha256::digest(id_input.as_bytes());
    let transfer_id = hex::encode(&id_digest[..16]);

    Ok(FileInfo {
        transfer_id,
        filename,
        file_size,
        chunk_size: chunk_size as u64,
        total_chunks,
        file_hash,
    })
}

/// Reads a single chunk by index using random-access file seeking so worker tasks
/// can read chunks concurrently without loading the whole file.
pub async fn read_chunk_at(
    path: impl AsRef<Path>,
    chunk_size: u64,
    file_size: u64,
    chunk_id: u64,
) -> Result<FileChunk> {
    if chunk_size == 0 {
        return Err(DropshipError::InvalidArgument(
            "chunk size must be greater than zero".to_owned(),
        ));
    }
    let total_chunks = if file_size == 0 {
        0
    } else {
        file_size.div_ceil(chunk_size)
    };
    if chunk_id >= total_chunks {
        return Err(DropshipError::InvalidArgument(format!(
            "chunk_id {chunk_id} out of range (total_chunks={total_chunks})"
        )));
    }

    let offset = chunk_id * chunk_size;
    let expected_len = file_size.saturating_sub(offset).min(chunk_size) as usize;

    let mut file = File::open(path.as_ref()).await?;
    file.seek(SeekFrom::Start(offset)).await?;

    let mut data = vec![0u8; expected_len];
    file.read_exact(&mut data).await?;

    let hash = sha256_hex(&data);
    Ok(FileChunk {
        id: chunk_id,
        data,
        hash,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    static FIXTURE_ID: AtomicUsize = AtomicUsize::new(0);

    async fn write_fixture(data: &[u8]) -> PathBuf {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let id = FIXTURE_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("dropship-chunk-test-{suffix}-{id}"));
        tokio::fs::write(&path, data).await.unwrap();
        path
    }

    #[tokio::test]
    async fn streams_chunks_and_hashes_partial_final_chunk() {
        let path = write_fixture(b"abcdefghij").await;
        let mut chunker = FileChunker::open(&path, 4).await.unwrap();

        assert_eq!(chunker.file_size(), 10);
        assert_eq!(chunker.total_chunks(), 3);
        assert_eq!(chunker.next_chunk().await.unwrap().unwrap().data, b"abcd");
        assert_eq!(chunker.next_chunk().await.unwrap().unwrap().data, b"efgh");
        assert_eq!(chunker.next_chunk().await.unwrap().unwrap().data, b"ij");
        assert!(chunker.next_chunk().await.unwrap().is_none());
        assert_eq!(
            chunker.file_hash().unwrap(),
            hex_digest(Sha256::digest(b"abcdefghij"))
        );

        tokio::fs::remove_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn hashes_empty_files_after_streaming_to_end() {
        let path = write_fixture(b"").await;
        let mut chunker = FileChunker::open(&path, DEFAULT_CHUNK_SIZE).await.unwrap();

        assert_eq!(chunker.total_chunks(), 0);
        assert!(chunker.next_chunk().await.unwrap().is_none());
        assert_eq!(chunker.file_hash().unwrap(), hex_digest(Sha256::digest([])));

        tokio::fs::remove_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_zero_chunk_size() {
        let path = write_fixture(b"data").await;
        let error = match FileChunker::open(&path, 0).await {
            Ok(_) => panic!("zero chunk size should be rejected"),
            Err(error) => error,
        };

        assert!(error
            .to_string()
            .contains("chunk size must be greater than zero"));
        tokio::fs::remove_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn reads_random_access_chunks_out_of_order() {
        let path = write_fixture(b"0123456789").await;
        let c2 = read_chunk_at(&path, 4, 10, 2).await.unwrap();
        let c0 = read_chunk_at(&path, 4, 10, 0).await.unwrap();
        let c1 = read_chunk_at(&path, 4, 10, 1).await.unwrap();

        assert_eq!(c2.data, b"89");
        assert_eq!(c0.data, b"0123");
        assert_eq!(c1.data, b"4567");

        tokio::fs::remove_file(path).await.unwrap();
    }
}

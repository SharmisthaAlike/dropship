use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::error::{DropshipError, Result};
use crate::protocol::{sanitize_filename, validate_transfer_id, FileInfo};
use crate::transfer::chunk::sha256_hex;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TransferState {
    InProgress,
    Paused,
    Completed,
    Failed,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TransferDirection {
    Send,
    Receive,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TransferManifest {
    pub transfer_id: String,
    pub direction: TransferDirection,
    pub filename: String,
    pub destination_path: Option<PathBuf>,
    pub source_path: Option<PathBuf>,
    pub file_size: u64,
    pub chunk_size: u64,
    pub total_chunks: u64,
    pub file_hash: String,
    pub completed_chunks: BTreeSet<u64>,
    #[serde(default)]
    pub chunk_hashes: BTreeMap<u64, String>,
    pub state: TransferState,
    pub created_at_unix: u64,
    pub updated_at_unix: u64,
    #[serde(default)]
    pub error: Option<String>,
}

impl TransferManifest {
    pub fn new_receive(info: &FileInfo, destination_dir: &Path) -> Result<Self> {
        info.validate()?;
        let safe_name = sanitize_filename(&info.filename)?;
        let now = unix_now();
        Ok(Self {
            transfer_id: info.transfer_id.clone(),
            direction: TransferDirection::Receive,
            filename: safe_name.clone(),
            destination_path: Some(destination_dir.join(safe_name)),
            source_path: None,
            file_size: info.file_size,
            chunk_size: info.chunk_size,
            total_chunks: info.total_chunks,
            file_hash: info.file_hash.clone(),
            completed_chunks: BTreeSet::new(),
            chunk_hashes: BTreeMap::new(),
            state: TransferState::InProgress,
            created_at_unix: now,
            updated_at_unix: now,
            error: None,
        })
    }

    pub fn new_send(info: &FileInfo, source_path: PathBuf) -> Result<Self> {
        info.validate()?;
        let now = unix_now();
        Ok(Self {
            transfer_id: info.transfer_id.clone(),
            direction: TransferDirection::Send,
            filename: info.filename.clone(),
            destination_path: None,
            source_path: Some(source_path),
            file_size: info.file_size,
            chunk_size: info.chunk_size,
            total_chunks: info.total_chunks,
            file_hash: info.file_hash.clone(),
            completed_chunks: BTreeSet::new(),
            chunk_hashes: BTreeMap::new(),
            state: TransferState::InProgress,
            created_at_unix: now,
            updated_at_unix: now,
            error: None,
        })
    }

    pub fn as_file_info(&self) -> FileInfo {
        FileInfo {
            transfer_id: self.transfer_id.clone(),
            filename: self.filename.clone(),
            file_size: self.file_size,
            chunk_size: self.chunk_size,
            total_chunks: self.total_chunks,
            file_hash: self.file_hash.clone(),
        }
    }

    pub fn missing_chunks(&self) -> Vec<u64> {
        (0..self.total_chunks)
            .filter(|id| !self.completed_chunks.contains(id))
            .collect()
    }

    pub fn is_complete(&self) -> bool {
        self.completed_chunks.len() as u64 == self.total_chunks
    }

    pub fn touch(&mut self) {
        self.updated_at_unix = unix_now();
    }
}

pub fn default_state_dir() -> PathBuf {
    if let Ok(custom) = std::env::var("DROPSHIP_STATE_DIR") {
        if !custom.is_empty() {
            return PathBuf::from(custom);
        }
    }
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".dropship")
}

pub fn transfer_dir(state_dir: &Path, transfer_id: &str) -> Result<PathBuf> {
    validate_transfer_id(transfer_id)?;
    Ok(state_dir.join("transfers").join(transfer_id))
}

pub fn manifest_path(state_dir: &Path, transfer_id: &str) -> Result<PathBuf> {
    Ok(transfer_dir(state_dir, transfer_id)?.join("manifest.json"))
}

pub fn chunk_path(state_dir: &Path, transfer_id: &str, chunk_id: u64) -> Result<PathBuf> {
    Ok(transfer_dir(state_dir, transfer_id)?.join(format!("chunk-{chunk_id:06}")))
}

pub async fn save_manifest(state_dir: &Path, manifest: &TransferManifest) -> Result<()> {
    let dir = transfer_dir(state_dir, &manifest.transfer_id)?;
    tokio::fs::create_dir_all(&dir).await?;

    let path = dir.join("manifest.json");
    let tmp_path = dir.join("manifest.json.tmp");
    let data = serde_json::to_vec_pretty(manifest)?;

    tokio::fs::write(&tmp_path, &data).await?;
    tokio::fs::rename(&tmp_path, &path).await?;
    Ok(())
}

pub async fn load_manifest(
    state_dir: &Path,
    transfer_id: &str,
) -> Result<Option<TransferManifest>> {
    let path = manifest_path(state_dir, transfer_id)?;
    if !tokio::fs::try_exists(&path).await? {
        return Ok(None);
    }
    let bytes = tokio::fs::read(&path).await?;
    let manifest: TransferManifest = serde_json::from_slice(&bytes)?;
    manifest.as_file_info().validate()?;
    Ok(Some(manifest))
}

pub async fn list_manifests(state_dir: &Path) -> Result<Vec<TransferManifest>> {
    let transfers_root = state_dir.join("transfers");
    if !tokio::fs::try_exists(&transfers_root).await? {
        return Ok(Vec::new());
    }
    let mut entries = tokio::fs::read_dir(&transfers_root).await?;
    let mut manifests = Vec::new();
    while let Some(entry) = entries.next_entry().await? {
        if entry.file_type().await?.is_dir() {
            let mpath = entry.path().join("manifest.json");
            if tokio::fs::try_exists(&mpath).await? {
                if let Ok(bytes) = tokio::fs::read(&mpath).await {
                    if let Ok(m) = serde_json::from_slice::<TransferManifest>(&bytes) {
                        manifests.push(m);
                    }
                }
            }
        }
    }
    manifests.sort_by_key(|m| std::cmp::Reverse(m.updated_at_unix));
    Ok(manifests)
}

/// Persists a verified chunk atomically into `<state_dir>/transfers/<id>/chunk-XXXXXX`.
pub async fn write_chunk_atomic(
    state_dir: &Path,
    transfer_id: &str,
    chunk_id: u64,
    data: &[u8],
) -> Result<()> {
    let dir = transfer_dir(state_dir, transfer_id)?;
    tokio::fs::create_dir_all(&dir).await?;
    let final_path = chunk_path(state_dir, transfer_id, chunk_id)?;
    let tmp_path = dir.join(format!("chunk-{chunk_id:06}.tmp"));

    tokio::fs::write(&tmp_path, data).await?;
    tokio::fs::rename(&tmp_path, &final_path).await?;
    Ok(())
}

/// Validates every chunk listed in `manifest.completed_chunks` against disk contents,
/// expected byte size, and recorded SHA-256 hash. Any missing or corrupted chunks are
/// removed from `completed_chunks` so they will be re-requested cleanly on resume.
pub async fn validate_existing_chunks(
    state_dir: &Path,
    manifest: &mut TransferManifest,
) -> Result<Vec<u64>> {
    let info = manifest.as_file_info();
    info.validate()?;

    let mut invalid = Vec::new();
    let existing: Vec<u64> = manifest.completed_chunks.iter().copied().collect();

    for chunk_id in existing {
        if chunk_id >= manifest.total_chunks {
            invalid.push(chunk_id);
            continue;
        }
        let path = chunk_path(state_dir, &manifest.transfer_id, chunk_id)?;
        let expected_len = info.expected_chunk_len(chunk_id)?;
        let valid = match tokio::fs::read(&path).await {
            Ok(bytes) => {
                if bytes.len() != expected_len {
                    false
                } else if let Some(expected_hash) = manifest.chunk_hashes.get(&chunk_id) {
                    sha256_hex(&bytes) == *expected_hash
                } else {
                    // If chunk_hashes did not record a hash yet, cannot trust unhashed disk chunk
                    false
                }
            }
            Err(_) => false,
        };

        if !valid {
            invalid.push(chunk_id);
            let _ = tokio::fs::remove_file(&path).await;
        }
    }

    for chunk_id in &invalid {
        manifest.completed_chunks.remove(chunk_id);
        manifest.chunk_hashes.remove(chunk_id);
    }

    if !invalid.is_empty() {
        manifest.touch();
        save_manifest(state_dir, manifest).await?;
    }

    Ok(invalid)
}

/// Reassembles all chunks into a staging file inside `dest_dir`, verifies the final
/// SHA-256 digest against `manifest.file_hash`, and atomically renames to the target path.
pub async fn reassemble_and_verify(
    state_dir: &Path,
    manifest: &TransferManifest,
    dest_dir: &Path,
    overwrite: bool,
) -> Result<PathBuf> {
    let info = manifest.as_file_info();
    info.validate()?;

    if !manifest.is_complete() {
        return Err(DropshipError::Integrity(format!(
            "cannot reassemble incomplete transfer: {}/{} chunks",
            manifest.completed_chunks.len(),
            manifest.total_chunks
        )));
    }

    let safe_name = sanitize_filename(&manifest.filename)?;
    tokio::fs::create_dir_all(dest_dir).await?;

    let final_path = dest_dir.join(&safe_name);
    if !overwrite && tokio::fs::try_exists(&final_path).await? {
        return Err(DropshipError::Security(format!(
            "destination file already exists (refusing overwrite without --overwrite): {}",
            final_path.display()
        )));
    }

    let staging_path = dest_dir.join(format!(".dropship-tmp-{}", manifest.transfer_id));
    let mut out = tokio::fs::File::create(&staging_path).await?;
    let mut file_hasher = Sha256::new();

    for chunk_id in 0..manifest.total_chunks {
        let cpath = chunk_path(state_dir, &manifest.transfer_id, chunk_id)?;
        let bytes = tokio::fs::read(&cpath).await.map_err(|e| {
            DropshipError::Integrity(format!("missing chunk {chunk_id} during reassembly: {e}"))
        })?;
        let expected_len = info.expected_chunk_len(chunk_id)?;
        if bytes.len() != expected_len {
            let _ = tokio::fs::remove_file(&staging_path).await;
            return Err(DropshipError::Integrity(format!(
                "chunk {chunk_id} length mismatch: expected {expected_len}, got {}",
                bytes.len()
            )));
        }
        if let Some(expected_chunk_hash) = manifest.chunk_hashes.get(&chunk_id) {
            let actual_chunk_hash = sha256_hex(&bytes);
            if actual_chunk_hash != *expected_chunk_hash {
                let _ = tokio::fs::remove_file(&staging_path).await;
                return Err(DropshipError::Integrity(format!(
                    "chunk {chunk_id} hash mismatch during reassembly"
                )));
            }
        }
        file_hasher.update(&bytes);
        out.write_all(&bytes).await?;
    }

    out.flush().await?;
    out.sync_all().await?;
    drop(out);

    let computed_hash = hex::encode(file_hasher.finalize());
    if computed_hash != manifest.file_hash {
        let _ = tokio::fs::remove_file(&staging_path).await;
        return Err(DropshipError::Integrity(format!(
            "final file hash mismatch: expected {}, got {computed_hash}",
            manifest.file_hash
        )));
    }

    tokio::fs::rename(&staging_path, &final_path).await?;
    Ok(final_path)
}

/// Removes chunk files once the completed file has been verified and renamed.
pub async fn cleanup_chunks(state_dir: &Path, transfer_id: &str, total_chunks: u64) -> Result<()> {
    for chunk_id in 0..total_chunks {
        let cpath = chunk_path(state_dir, transfer_id, chunk_id)?;
        let _ = tokio::fs::remove_file(&cpath).await;
    }
    Ok(())
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transfer::chunk::build_file_info;
    use tempfile::tempdir;

    #[tokio::test]
    async fn persists_validates_and_reassembles_chunks() {
        let tmp = tempdir().unwrap();
        let src_path = tmp.path().join("sample.bin");
        let payload = b"hello world from dropship chunk test!";
        tokio::fs::write(&src_path, payload).await.unwrap();

        let info = build_file_info(&src_path, 10).await.unwrap();
        let state_dir = tmp.path().join("state");
        let dest_dir = tmp.path().join("dest");

        let mut manifest = TransferManifest::new_receive(&info, &dest_dir).unwrap();
        for chunk_id in 0..info.total_chunks {
            let start = (chunk_id * info.chunk_size) as usize;
            let end = ((chunk_id + 1) * info.chunk_size as u64).min(info.file_size) as usize;
            let slice = &payload[start..end];
            write_chunk_atomic(&state_dir, &info.transfer_id, chunk_id, slice)
                .await
                .unwrap();
            manifest.completed_chunks.insert(chunk_id);
            manifest.chunk_hashes.insert(chunk_id, sha256_hex(slice));
        }
        save_manifest(&state_dir, &manifest).await.unwrap();

        let mut loaded = load_manifest(&state_dir, &info.transfer_id)
            .await
            .unwrap()
            .unwrap();
        let invalid = validate_existing_chunks(&state_dir, &mut loaded)
            .await
            .unwrap();
        assert!(invalid.is_empty());

        let final_file = reassemble_and_verify(&state_dir, &loaded, &dest_dir, false)
            .await
            .unwrap();
        assert_eq!(tokio::fs::read(&final_file).await.unwrap(), payload);
    }

    #[tokio::test]
    async fn detects_corrupt_or_missing_chunks_on_resume() {
        let tmp = tempdir().unwrap();
        let src_path = tmp.path().join("data.txt");
        let payload = b"AAAABBBBCCCC";
        tokio::fs::write(&src_path, payload).await.unwrap();

        let info = build_file_info(&src_path, 4).await.unwrap();
        let state_dir = tmp.path().join("state");
        let dest_dir = tmp.path().join("dest");

        let mut manifest = TransferManifest::new_receive(&info, &dest_dir).unwrap();
        for chunk_id in 0..3 {
            let slice = &payload[(chunk_id * 4) as usize..((chunk_id + 1) * 4) as usize];
            write_chunk_atomic(&state_dir, &info.transfer_id, chunk_id, slice)
                .await
                .unwrap();
            manifest.completed_chunks.insert(chunk_id);
            manifest.chunk_hashes.insert(chunk_id, sha256_hex(slice));
        }
        save_manifest(&state_dir, &manifest).await.unwrap();

        // Corrupt chunk 1 and delete chunk 2
        let c1 = chunk_path(&state_dir, &info.transfer_id, 1).unwrap();
        tokio::fs::write(&c1, b"XXXX").await.unwrap();
        let c2 = chunk_path(&state_dir, &info.transfer_id, 2).unwrap();
        tokio::fs::remove_file(&c2).await.unwrap();

        let mut loaded = load_manifest(&state_dir, &info.transfer_id)
            .await
            .unwrap()
            .unwrap();
        let invalid = validate_existing_chunks(&state_dir, &mut loaded)
            .await
            .unwrap();
        assert_eq!(invalid, vec![1, 2]);
        assert_eq!(loaded.missing_chunks(), vec![1, 2]);
    }
}

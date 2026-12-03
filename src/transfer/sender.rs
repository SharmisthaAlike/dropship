use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::{mpsc, Semaphore};
use tracing::{debug, info, warn};

use crate::crypto::PeerIdentity;
use crate::error::{DropshipError, Result};
use crate::network::{EncryptedReader, EncryptedWriter, PeerConnection, RetryPolicy};
use crate::protocol::{ChunkData, FileInfo, Message, TransferError};
use crate::transfer::chunk::{build_file_info, read_chunk_at};
use crate::transfer::manifest::{save_manifest, TransferManifest, TransferState};
use crate::transfer::progress::{EventSender, ProgressTracker, TransferEvent};

#[derive(Debug, Clone)]
pub struct SendConfig {
    pub chunk_size: usize,
    pub workers: usize,
    pub retry_policy: RetryPolicy,
    pub state_dir: PathBuf,
}

#[derive(Debug, Clone)]
pub struct SendSummary {
    pub transfer_id: String,
    pub filename: String,
    pub file_size: u64,
    pub total_chunks: u64,
    pub file_hash: String,
    pub chunks_sent_this_session: u64,
    pub elapsed_secs: f64,
    pub avg_speed_bytes_per_sec: f64,
}

/// Sends a local file to a listening peer with end-to-end encryption,
/// parallel chunk reading/hashing, automatic resume, and connection recovery.
pub async fn send_file(
    source_path: &Path,
    address: &str,
    identity: &PeerIdentity,
    config: &SendConfig,
    events: Option<&EventSender>,
) -> Result<SendSummary> {
    if !tokio::fs::try_exists(source_path).await? {
        return Err(DropshipError::InvalidArgument(format!(
            "source file does not exist: {}",
            source_path.display()
        )));
    }
    let meta = tokio::fs::metadata(source_path).await?;
    if !meta.is_file() {
        return Err(DropshipError::InvalidArgument(format!(
            "source path is not a regular file: {}",
            source_path.display()
        )));
    }

    let file_info = build_file_info(source_path, config.chunk_size).await?;
    let mut manifest = TransferManifest::new_send(&file_info, source_path.to_path_buf())?;
    save_manifest(&config.state_dir, &manifest).await?;

    if let Some(tx) = events {
        let _ = tx.send(TransferEvent::TransferStarted {
            transfer_id: file_info.transfer_id.clone(),
            filename: file_info.filename.clone(),
            file_size: file_info.file_size,
            total_chunks: file_info.total_chunks,
        });
    }

    let overall_start = Instant::now();
    let mut total_chunks_sent_session = 0u64;
    let max_recovery_rounds = config.retry_policy.max_retries.saturating_add(1);

    for round in 0..max_recovery_rounds {
        let conn = PeerConnection::connect(address, identity, &config.retry_policy).await?;
        info!(
            remote_peer = %conn.remote_hello.peer_id,
            transfer_id = %file_info.transfer_id,
            round,
            "connected to peer for file transfer"
        );

        match run_send_session(
            source_path,
            &file_info,
            &mut manifest,
            conn,
            config.workers.max(1),
            &config.state_dir,
            events,
        )
        .await
        {
            Ok(sent_now) => {
                total_chunks_sent_session += sent_now;
                manifest.state = TransferState::Completed;
                for id in 0..file_info.total_chunks {
                    manifest.completed_chunks.insert(id);
                }
                manifest.touch();
                save_manifest(&config.state_dir, &manifest).await?;

                let elapsed = overall_start.elapsed().as_secs_f64();
                let bytes_sent = total_chunks_sent_session * file_info.chunk_size;
                let avg_speed = if elapsed > 0.001 {
                    bytes_sent.min(file_info.file_size) as f64 / elapsed
                } else {
                    0.0
                };

                if let Some(tx) = events {
                    let _ = tx.send(TransferEvent::TransferCompleted {
                        transfer_id: file_info.transfer_id.clone(),
                        output_path: None,
                        elapsed_secs: elapsed,
                        avg_speed_bytes_per_sec: avg_speed,
                    });
                }

                return Ok(SendSummary {
                    transfer_id: file_info.transfer_id,
                    filename: file_info.filename,
                    file_size: file_info.file_size,
                    total_chunks: file_info.total_chunks,
                    file_hash: file_info.file_hash,
                    chunks_sent_this_session: total_chunks_sent_session,
                    elapsed_secs: elapsed,
                    avg_speed_bytes_per_sec: avg_speed,
                });
            }
            Err(err) if is_recoverable(&err) && round + 1 < max_recovery_rounds => {
                warn!(%err, round, "transfer connection interrupted; recovering");
                manifest.state = TransferState::Paused;
                manifest.touch();
                let _ = save_manifest(&config.state_dir, &manifest).await;
                if let Some(tx) = events {
                    let _ = tx.send(TransferEvent::TransferPaused {
                        transfer_id: file_info.transfer_id.clone(),
                        reason: err.to_string(),
                    });
                }
                tokio::time::sleep(config.retry_policy.backoff_for_attempt(round)).await;
            }
            Err(err) => {
                manifest.state = TransferState::Failed;
                manifest.error = Some(err.to_string());
                manifest.touch();
                let _ = save_manifest(&config.state_dir, &manifest).await;
                if let Some(tx) = events {
                    let _ = tx.send(TransferEvent::TransferFailed {
                        transfer_id: file_info.transfer_id.clone(),
                        error: err.to_string(),
                    });
                }
                return Err(err);
            }
        }
    }

    Err(DropshipError::ConnectionFailed {
        attempts: max_recovery_rounds,
        reason: "exceeded transfer recovery attempts".to_owned(),
    })
}

fn is_recoverable(err: &DropshipError) -> bool {
    matches!(
        err,
        DropshipError::Io(_)
            | DropshipError::Timeout(_)
            | DropshipError::ConnectionFailed { .. }
            | DropshipError::Protocol(_)
    )
}

async fn run_send_session(
    source_path: &Path,
    file_info: &FileInfo,
    manifest: &mut TransferManifest,
    mut conn: PeerConnection,
    workers: usize,
    state_dir: &Path,
    events: Option<&EventSender>,
) -> Result<u64> {
    conn.writer
        .write_message(&Message::FileInfo(file_info.clone()))
        .await?;

    let resume_msg = conn.reader.read_message().await?;
    let already_have = match resume_msg {
        Message::ResumeState(state) => {
            if state.transfer_id != file_info.transfer_id {
                return Err(DropshipError::Protocol(
                    "ResumeState transfer_id mismatch".to_owned(),
                ));
            }
            state.completed_chunks
        }
        Message::TransferError(err) => {
            return Err(DropshipError::RemoteTransfer {
                code: err.code,
                message: err.message,
            });
        }
        other => {
            return Err(DropshipError::Protocol(format!(
                "expected ResumeState from receiver, got {other:?}"
            )));
        }
    };

    for id in &already_have {
        manifest.completed_chunks.insert(*id);
    }
    manifest.state = TransferState::InProgress;
    manifest.touch();
    save_manifest(state_dir, manifest).await?;

    let initial_bytes: u64 = already_have
        .iter()
        .filter_map(|&id| file_info.expected_chunk_len(id).ok().map(|l| l as u64))
        .sum();

    if !already_have.is_empty() {
        if let Some(tx) = events {
            let _ = tx.send(TransferEvent::TransferResumed {
                transfer_id: file_info.transfer_id.clone(),
                existing_chunks: already_have.len() as u64,
                total_chunks: file_info.total_chunks,
            });
        }
    }

    let tracker = ProgressTracker::new(
        file_info.transfer_id.clone(),
        file_info.filename.clone(),
        file_info.file_size,
        initial_bytes,
        already_have.len() as u64,
        file_info.total_chunks,
        1,
    );

    serve_chunk_requests(
        source_path,
        file_info,
        conn.reader,
        conn.writer,
        workers,
        Some(tracker),
        events,
    )
    .await
}

/// Concurrent chunk request server shared by `send_file` and `listen --share` / `serve`.
pub async fn serve_chunk_requests(
    source_path: &Path,
    file_info: &FileInfo,
    mut reader: EncryptedReader,
    mut writer: EncryptedWriter,
    workers: usize,
    mut tracker: Option<ProgressTracker>,
    events: Option<&EventSender>,
) -> Result<u64> {
    let workers = workers.max(1);
    let semaphore = Arc::new(Semaphore::new(workers));
    let (out_tx, mut out_rx) = mpsc::channel::<Message>(workers * 2);

    let writer_handle = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            writer.write_message(&msg).await?;
        }
        Ok::<(), DropshipError>(())
    });

    let source_path = source_path.to_path_buf();
    let mut chunks_sent = 0u64;

    loop {
        let msg = match reader.read_message().await {
            Ok(m) => m,
            Err(err) => {
                drop(out_tx);
                let _ = writer_handle.await;
                return Err(err);
            }
        };

        match msg {
            Message::ChunkRequest(req) => {
                if req.transfer_id != file_info.transfer_id
                    || req.chunk_id >= file_info.total_chunks
                {
                    let _ = out_tx
                        .send(Message::TransferError(TransferError {
                            transfer_id: req.transfer_id,
                            code: "INVALID_CHUNK_REQUEST".to_owned(),
                            message: format!("invalid chunk request {}", req.chunk_id),
                        }))
                        .await;
                    continue;
                }

                let permit =
                    semaphore.clone().acquire_owned().await.map_err(|_| {
                        DropshipError::Protocol("worker semaphore closed".to_owned())
                    })?;
                let path = source_path.clone();
                let chunk_size = file_info.chunk_size;
                let file_size = file_info.file_size;
                let tid = file_info.transfer_id.clone();
                let tx = out_tx.clone();

                tokio::spawn(async move {
                    let _permit = permit;
                    match read_chunk_at(&path, chunk_size, file_size, req.chunk_id).await {
                        Ok(chunk) => {
                            let msg = Message::ChunkData(ChunkData {
                                transfer_id: tid,
                                chunk_id: chunk.id,
                                chunk_hash: chunk.hash,
                                payload: chunk.data,
                            });
                            let _ = tx.send(msg).await;
                        }
                        Err(err) => {
                            let _ = tx
                                .send(Message::TransferError(TransferError {
                                    transfer_id: tid,
                                    code: "READ_FAILED".to_owned(),
                                    message: err.to_string(),
                                }))
                                .await;
                        }
                    }
                });
            }
            Message::ChunkAck(ack) => {
                if ack.accepted {
                    chunks_sent += 1;
                    if let Some(ref mut t) = tracker {
                        if let Ok(len) = file_info.expected_chunk_len(ack.chunk_id) {
                            t.record_chunk(len as u64);
                            if let Some(ev) = events {
                                let _ = ev.send(t.to_event());
                            }
                        }
                    }
                } else {
                    debug!(chunk_id = ack.chunk_id, error = ?ack.error, "peer rejected chunk");
                }
            }
            Message::Ping(seq) => {
                let _ = out_tx.send(Message::Pong(seq)).await;
            }
            Message::TransferComplete(complete) => {
                if complete.transfer_id != file_info.transfer_id {
                    drop(out_tx);
                    let _ = writer_handle.await;
                    return Err(DropshipError::Protocol(
                        "TransferComplete transfer_id mismatch".to_owned(),
                    ));
                }
                if complete.file_hash != file_info.file_hash {
                    drop(out_tx);
                    let _ = writer_handle.await;
                    return Err(DropshipError::Integrity(
                        "receiver reported mismatched final file hash".to_owned(),
                    ));
                }
                drop(out_tx);
                writer_handle
                    .await
                    .map_err(|e| DropshipError::Protocol(format!("writer task failed: {e}")))??;
                return Ok(chunks_sent);
            }
            Message::TransferError(err) => {
                drop(out_tx);
                let _ = writer_handle.await;
                return Err(DropshipError::RemoteTransfer {
                    code: err.code,
                    message: err.message,
                });
            }
            other => {
                warn!(?other, "unexpected message in sender loop");
            }
        }
    }
}

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch, Mutex, RwLock};
use tracing::{info, warn};

use crate::crypto::PeerIdentity;
use crate::error::{DropshipError, Result};
use crate::network::{
    run_announcer, EncryptedReader, EncryptedWriter, PeerConnection, RetryPolicy,
};
use crate::protocol::{
    ChunkAck, ChunkData, ChunkRequest, FileInfo, Message, PullRequest, ResumeState,
    TransferComplete, TransferError,
};
use crate::transfer::chunk::{build_file_info, sha256_hex};
use crate::transfer::manifest::{
    cleanup_chunks, load_manifest, reassemble_and_verify, save_manifest, validate_existing_chunks,
    write_chunk_atomic, TransferManifest, TransferState,
};
use crate::transfer::progress::{EventSender, ProgressTracker, TransferEvent};
use crate::transfer::sender::serve_chunk_requests;

#[derive(Debug, Clone)]
pub struct ListenConfig {
    pub port: u16,
    pub discovery_port: u16,
    pub enable_discovery: bool,
    pub output_dir: PathBuf,
    pub state_dir: PathBuf,
    pub workers: usize,
    pub overwrite: bool,
    pub io_timeout: Duration,
    pub shared_files: Vec<PathBuf>,
    pub chunk_size: usize,
}

#[derive(Debug, Clone)]
pub struct SharedEntry {
    pub info: FileInfo,
    pub path: PathBuf,
}

#[derive(Debug, Clone)]
pub struct ReceiveSummary {
    pub transfer_id: String,
    pub filename: String,
    pub output_path: PathBuf,
    pub file_size: u64,
    pub total_chunks: u64,
    pub file_hash: String,
    pub resumed_chunks: u64,
    pub elapsed_secs: f64,
    pub avg_speed_bytes_per_sec: f64,
}

type TransferLockMap = Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>;

struct PullWorkerContext {
    info: FileInfo,
    scheduler: Arc<Mutex<ChunkScheduler>>,
    manifest: Arc<Mutex<TransferManifest>>,
    tracker: Arc<Mutex<ProgressTracker>>,
    state_dir: PathBuf,
    workers: usize,
    events: Option<EventSender>,
}

/// Runs the listener loop, accepting encrypted peer connections for both incoming file
/// pushes (`dropship send`) and outgoing pull/multi-peer chunk serving (`dropship receive`).
pub async fn run_listener(
    listener: TcpListener,
    identity: PeerIdentity,
    config: ListenConfig,
    events: Option<EventSender>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let local_port = listener.local_addr()?.port();
    let mut shared_map: HashMap<String, SharedEntry> = HashMap::new();
    for path in &config.shared_files {
        let info = build_file_info(path, config.chunk_size).await?;
        info!(transfer_id = %info.transfer_id, filename = %info.filename, "sharing file");
        shared_map.insert(
            info.transfer_id.clone(),
            SharedEntry {
                info,
                path: path.clone(),
            },
        );
    }
    let shared = Arc::new(RwLock::new(shared_map));
    let active_transfers: TransferLockMap = Arc::new(Mutex::new(HashMap::new()));

    let (ann_tx, ann_rx) = watch::channel(false);
    if config.enable_discovery {
        let ann_identity = identity.clone();
        let dport = config.discovery_port;
        tokio::spawn(async move {
            if let Err(err) = run_announcer(
                ann_identity,
                local_port,
                dport,
                Duration::from_millis(750),
                ann_rx,
            )
            .await
            {
                warn!(%err, "discovery announcer stopped");
            }
        });
    }

    loop {
        tokio::select! {
            accept_res = listener.accept() => {
                let (stream, addr) = accept_res?;
                let id = identity.clone();
                let cfg = config.clone();
                let shared_ref = shared.clone();
                let locks_ref = active_transfers.clone();
                let ev = events.clone();
                tokio::spawn(async move {
                    if let Err(err) = handle_incoming_connection(
                        stream,
                        &id,
                        &cfg,
                        &shared_ref,
                        &locks_ref,
                        ev.as_ref(),
                    )
                    .await
                    {
                        warn!(%addr, %err, "peer session ended with error");
                    }
                });
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }

    let _ = ann_tx.send(true);
    Ok(())
}

async fn handle_incoming_connection(
    stream: tokio::net::TcpStream,
    identity: &PeerIdentity,
    config: &ListenConfig,
    shared: &Arc<RwLock<HashMap<String, SharedEntry>>>,
    transfer_locks: &TransferLockMap,
    events: Option<&EventSender>,
) -> Result<()> {
    let mut conn = PeerConnection::accept(stream, identity, config.io_timeout).await?;
    let first = conn.reader.read_message().await?;

    match first {
        Message::FileInfo(info) => {
            if let Err(e) = info.validate() {
                let _ = conn
                    .writer
                    .write_message(&Message::TransferError(TransferError {
                        transfer_id: info.transfer_id.clone(),
                        code: "INVALID_METADATA".to_owned(),
                        message: e.to_string(),
                    }))
                    .await;
                return Err(e);
            }

            // Serialize concurrent pushes for the exact same transfer_id
            let lock = {
                let mut map = transfer_locks.lock().await;
                map.entry(info.transfer_id.clone())
                    .or_insert_with(|| Arc::new(Mutex::new(())))
                    .clone()
            };
            let _guard = lock.lock().await;

            receive_push_session(info, conn, config, events).await?;
        }
        Message::PullRequest(req) => {
            let entry = {
                let map = shared.read().await;
                map.get(&req.transfer_id).cloned()
            };
            match entry {
                Some(shared_file) => {
                    conn.writer
                        .write_message(&Message::FileInfo(shared_file.info.clone()))
                        .await?;
                    let _ = serve_chunk_requests(
                        &shared_file.path,
                        &shared_file.info,
                        conn.reader,
                        conn.writer,
                        config.workers.max(1),
                        None,
                        None,
                    )
                    .await?;
                }
                None => {
                    conn.writer
                        .write_message(&Message::TransferError(TransferError {
                            transfer_id: req.transfer_id.clone(),
                            code: "TRANSFER_NOT_FOUND".to_owned(),
                            message: format!(
                                "transfer {} is not shared by this peer",
                                req.transfer_id
                            ),
                        }))
                        .await?;
                }
            }
        }
        other => {
            return Err(DropshipError::Protocol(format!(
                "expected FileInfo or PullRequest, got {other:?}"
            )));
        }
    }

    Ok(())
}

async fn receive_push_session(
    info: FileInfo,
    mut conn: PeerConnection,
    config: &ListenConfig,
    events: Option<&EventSender>,
) -> Result<ReceiveSummary> {
    let start = Instant::now();
    let target_dest = config.output_dir.join(&info.filename);
    if !config.overwrite && tokio::fs::try_exists(&target_dest).await? {
        let msg = format!(
            "destination file already exists (refusing overwrite without --overwrite): {}",
            target_dest.display()
        );
        let _ = conn
            .writer
            .write_message(&Message::TransferError(TransferError {
                transfer_id: info.transfer_id.clone(),
                code: "DESTINATION_EXISTS".to_owned(),
                message: msg.clone(),
            }))
            .await;
        return Err(DropshipError::Security(msg));
    }

    let mut manifest =
        prepare_receive_manifest(&info, &config.state_dir, &config.output_dir).await?;
    let resumed_chunks = manifest.completed_chunks.len() as u64;
    let existing: Vec<u64> = manifest.completed_chunks.iter().copied().collect();

    conn.writer
        .write_message(&Message::ResumeState(ResumeState {
            transfer_id: info.transfer_id.clone(),
            completed_chunks: existing,
        }))
        .await?;

    if resumed_chunks > 0 {
        if let Some(tx) = events {
            let _ = tx.send(TransferEvent::TransferResumed {
                transfer_id: info.transfer_id.clone(),
                existing_chunks: resumed_chunks,
                total_chunks: info.total_chunks,
            });
        }
    } else if let Some(tx) = events {
        let _ = tx.send(TransferEvent::TransferStarted {
            transfer_id: info.transfer_id.clone(),
            filename: info.filename.clone(),
            file_size: info.file_size,
            total_chunks: info.total_chunks,
        });
    }

    let initial_bytes: u64 = manifest
        .completed_chunks
        .iter()
        .filter_map(|&id| info.expected_chunk_len(id).ok().map(|l| l as u64))
        .sum();
    let mut tracker = ProgressTracker::new(
        info.transfer_id.clone(),
        info.filename.clone(),
        info.file_size,
        initial_bytes,
        resumed_chunks,
        info.total_chunks,
        1,
    );

    if !manifest.is_complete() {
        let workers = config.workers.max(1);
        let mut pending: VecDeque<u64> = manifest.missing_chunks().into_iter().collect();
        let mut in_flight: HashSet<u64> = HashSet::new();

        // Pipeline up to `workers` chunk requests concurrently
        while in_flight.len() < workers {
            if let Some(chunk_id) = pending.pop_front() {
                in_flight.insert(chunk_id);
                conn.writer
                    .write_message(&Message::ChunkRequest(ChunkRequest {
                        transfer_id: info.transfer_id.clone(),
                        chunk_id,
                    }))
                    .await?;
            } else {
                break;
            }
        }

        while !in_flight.is_empty() {
            let msg = match conn.reader.read_message().await {
                Ok(m) => m,
                Err(err) => {
                    manifest.state = TransferState::Paused;
                    manifest.touch();
                    let _ = save_manifest(&config.state_dir, &manifest).await;
                    if let Some(tx) = events {
                        let _ = tx.send(TransferEvent::TransferPaused {
                            transfer_id: info.transfer_id.clone(),
                            reason: err.to_string(),
                        });
                    }
                    return Err(err);
                }
            };

            match msg {
                Message::ChunkData(chunk) => {
                    if chunk.transfer_id != info.transfer_id || !in_flight.remove(&chunk.chunk_id) {
                        return Err(DropshipError::Security(format!(
                            "unexpected or duplicate ChunkData for chunk {}",
                            chunk.chunk_id
                        )));
                    }

                    let expected_len = info.expected_chunk_len(chunk.chunk_id)?;
                    if chunk.payload.len() != expected_len {
                        let _ = conn
                            .writer
                            .write_message(&Message::ChunkAck(ChunkAck {
                                transfer_id: info.transfer_id.clone(),
                                chunk_id: chunk.chunk_id,
                                accepted: false,
                                error: Some("chunk length mismatch".to_owned()),
                            }))
                            .await;
                        return Err(DropshipError::Integrity(format!(
                            "chunk {} length mismatch: expected {expected_len}, got {}",
                            chunk.chunk_id,
                            chunk.payload.len()
                        )));
                    }

                    let actual_hash = sha256_hex(&chunk.payload);
                    if actual_hash != chunk.chunk_hash {
                        let _ = conn
                            .writer
                            .write_message(&Message::ChunkAck(ChunkAck {
                                transfer_id: info.transfer_id.clone(),
                                chunk_id: chunk.chunk_id,
                                accepted: false,
                                error: Some("chunk hash mismatch".to_owned()),
                            }))
                            .await;
                        return Err(DropshipError::Integrity(format!(
                            "chunk {} hash mismatch",
                            chunk.chunk_id
                        )));
                    }

                    write_chunk_atomic(
                        &config.state_dir,
                        &info.transfer_id,
                        chunk.chunk_id,
                        &chunk.payload,
                    )
                    .await?;

                    manifest.completed_chunks.insert(chunk.chunk_id);
                    manifest.chunk_hashes.insert(chunk.chunk_id, actual_hash);
                    manifest.touch();

                    // Persist every chunk for small/medium transfers, or every 4 chunks + completion for huge ones
                    if info.total_chunks <= 256
                        || manifest.completed_chunks.len() % 4 == 0
                        || manifest.is_complete()
                    {
                        save_manifest(&config.state_dir, &manifest).await?;
                    }

                    conn.writer
                        .write_message(&Message::ChunkAck(ChunkAck {
                            transfer_id: info.transfer_id.clone(),
                            chunk_id: chunk.chunk_id,
                            accepted: true,
                            error: None,
                        }))
                        .await?;

                    tracker.record_chunk(expected_len as u64);
                    if let Some(tx) = events {
                        let _ = tx.send(TransferEvent::ChunkVerified {
                            transfer_id: info.transfer_id.clone(),
                            chunk_id: chunk.chunk_id,
                            chunk_bytes: expected_len as u64,
                            completed_chunks: manifest.completed_chunks.len() as u64,
                            total_chunks: info.total_chunks,
                        });
                        let _ = tx.send(tracker.to_event());
                    }

                    if let Some(next_id) = pending.pop_front() {
                        in_flight.insert(next_id);
                        conn.writer
                            .write_message(&Message::ChunkRequest(ChunkRequest {
                                transfer_id: info.transfer_id.clone(),
                                chunk_id: next_id,
                            }))
                            .await?;
                    }
                }
                Message::TransferError(err) => {
                    manifest.state = TransferState::Paused;
                    manifest.error = Some(err.message.clone());
                    manifest.touch();
                    save_manifest(&config.state_dir, &manifest).await?;
                    return Err(DropshipError::RemoteTransfer {
                        code: err.code,
                        message: err.message,
                    });
                }
                other => {
                    warn!(?other, "unexpected message while receiving chunks");
                }
            }
        }
    }

    let output_path = reassemble_and_verify(
        &config.state_dir,
        &manifest,
        &config.output_dir,
        config.overwrite,
    )
    .await?;

    manifest.state = TransferState::Completed;
    manifest.destination_path = Some(output_path.clone());
    manifest.touch();
    save_manifest(&config.state_dir, &manifest).await?;
    let _ = cleanup_chunks(&config.state_dir, &info.transfer_id, info.total_chunks).await;

    conn.writer
        .write_message(&Message::TransferComplete(TransferComplete {
            transfer_id: info.transfer_id.clone(),
            file_hash: info.file_hash.clone(),
        }))
        .await?;

    let elapsed_secs = start.elapsed().as_secs_f64();
    let snap = tracker.snapshot();
    if let Some(tx) = events {
        let _ = tx.send(TransferEvent::TransferCompleted {
            transfer_id: info.transfer_id.clone(),
            output_path: Some(output_path.clone()),
            elapsed_secs,
            avg_speed_bytes_per_sec: snap.speed_bytes_per_sec,
        });
    }

    Ok(ReceiveSummary {
        transfer_id: info.transfer_id,
        filename: info.filename,
        output_path,
        file_size: info.file_size,
        total_chunks: info.total_chunks,
        file_hash: info.file_hash,
        resumed_chunks,
        elapsed_secs,
        avg_speed_bytes_per_sec: snap.speed_bytes_per_sec,
    })
}

async fn prepare_receive_manifest(
    info: &FileInfo,
    state_dir: &Path,
    output_dir: &Path,
) -> Result<TransferManifest> {
    if let Some(mut existing) = load_manifest(state_dir, &info.transfer_id).await? {
        if existing.file_hash != info.file_hash
            || existing.file_size != info.file_size
            || existing.chunk_size != info.chunk_size
        {
            return Err(DropshipError::Security(
                "existing manifest metadata does not match incoming FileInfo".to_owned(),
            ));
        }
        // Always revalidate disk chunks on resume!
        let _invalid = validate_existing_chunks(state_dir, &mut existing).await?;
        existing.state = TransferState::InProgress;
        existing.touch();
        save_manifest(state_dir, &existing).await?;
        Ok(existing)
    } else {
        let manifest = TransferManifest::new_receive(info, output_dir)?;
        save_manifest(state_dir, &manifest).await?;
        Ok(manifest)
    }
}

/// Shared work queue used to pull chunks concurrently across one or multiple peers.
struct ChunkScheduler {
    pending: VecDeque<u64>,
    in_flight: HashSet<u64>,
    completed: HashSet<u64>,
    total_chunks: u64,
}

impl ChunkScheduler {
    fn new(
        missing: Vec<u64>,
        already_completed: &std::collections::BTreeSet<u64>,
        total_chunks: u64,
    ) -> Self {
        Self {
            pending: missing.into_iter().collect(),
            in_flight: HashSet::new(),
            completed: already_completed.iter().copied().collect(),
            total_chunks,
        }
    }

    fn take_next(&mut self) -> Option<u64> {
        let next = self.pending.pop_front()?;
        self.in_flight.insert(next);
        Some(next)
    }

    fn requeue(&mut self, chunk_id: u64) {
        if self.in_flight.remove(&chunk_id) && !self.completed.contains(&chunk_id) {
            self.pending.push_front(chunk_id);
        }
    }

    fn mark_completed(&mut self, chunk_id: u64) -> bool {
        self.in_flight.remove(&chunk_id);
        self.completed.insert(chunk_id)
    }

    fn is_done(&self) -> bool {
        self.completed.len() as u64 == self.total_chunks
    }
}

#[derive(Debug, Clone)]
pub struct PullConfig {
    pub output_dir: PathBuf,
    pub state_dir: PathBuf,
    pub workers_per_peer: usize,
    pub overwrite: bool,
    pub retry_policy: RetryPolicy,
}

/// Downloads a transfer identified by `transfer_id` in parallel from 1 or more peers!
/// Each peer fetches distinct chunks concurrently via the shared [`ChunkScheduler`];
/// if a peer fails mid-transfer, its in-flight chunks are seamlessly re-assigned to surviving peers.
pub async fn receive_from_peers(
    transfer_id: &str,
    peer_addresses: &[String],
    identity: &PeerIdentity,
    config: &PullConfig,
    events: Option<&EventSender>,
) -> Result<ReceiveSummary> {
    if peer_addresses.is_empty() {
        return Err(DropshipError::InvalidArgument(
            "at least one peer address is required".to_owned(),
        ));
    }

    let start = Instant::now();
    let mut connected: Vec<(String, PeerConnection, FileInfo)> = Vec::new();
    let mut first_info: Option<FileInfo> = None;

    for addr in peer_addresses {
        let mut conn = PeerConnection::connect(addr, identity, &config.retry_policy).await?;
        conn.writer
            .write_message(&Message::PullRequest(PullRequest {
                transfer_id: transfer_id.to_owned(),
            }))
            .await?;

        let info = match conn.reader.read_message().await? {
            Message::FileInfo(i) => i,
            Message::TransferError(err) => {
                return Err(DropshipError::RemoteTransfer {
                    code: err.code,
                    message: err.message,
                });
            }
            other => {
                return Err(DropshipError::Protocol(format!(
                    "expected FileInfo from peer {addr}, got {other:?}"
                )));
            }
        };
        info.validate()?;
        if info.transfer_id != transfer_id {
            return Err(DropshipError::Security(
                "peer returned mismatched transfer_id".to_owned(),
            ));
        }

        if let Some(ref base) = first_info {
            if base.file_hash != info.file_hash
                || base.file_size != info.file_size
                || base.chunk_size != info.chunk_size
            {
                return Err(DropshipError::Security(format!(
                    "peer {addr} advertised conflicting file metadata for {transfer_id}"
                )));
            }
        } else {
            first_info = Some(info.clone());
        }

        connected.push((addr.clone(), conn, info));
    }

    let info = first_info.expect("at least one peer connected");
    let manifest = prepare_receive_manifest(&info, &config.state_dir, &config.output_dir).await?;
    let resumed_chunks = manifest.completed_chunks.len() as u64;
    let peer_count = connected.len();

    if resumed_chunks > 0 {
        if let Some(tx) = events {
            let _ = tx.send(TransferEvent::TransferResumed {
                transfer_id: info.transfer_id.clone(),
                existing_chunks: resumed_chunks,
                total_chunks: info.total_chunks,
            });
        }
    } else if let Some(tx) = events {
        let _ = tx.send(TransferEvent::TransferStarted {
            transfer_id: info.transfer_id.clone(),
            filename: info.filename.clone(),
            file_size: info.file_size,
            total_chunks: info.total_chunks,
        });
    }

    let initial_bytes: u64 = manifest
        .completed_chunks
        .iter()
        .filter_map(|&id| info.expected_chunk_len(id).ok().map(|l| l as u64))
        .sum();
    let tracker = Arc::new(Mutex::new(ProgressTracker::new(
        info.transfer_id.clone(),
        info.filename.clone(),
        info.file_size,
        initial_bytes,
        resumed_chunks,
        info.total_chunks,
        peer_count,
    )));

    let scheduler = Arc::new(Mutex::new(ChunkScheduler::new(
        manifest.missing_chunks(),
        &manifest.completed_chunks,
        info.total_chunks,
    )));
    let manifest_arc = Arc::new(Mutex::new(manifest));

    if !scheduler.lock().await.is_done() {
        let mut peer_handles = Vec::with_capacity(connected.len());
        let mut peer_writers: Vec<Arc<Mutex<Option<EncryptedWriter>>>> = Vec::new();

        for (_addr, conn, _) in connected {
            let ctx = PullWorkerContext {
                info: info.clone(),
                scheduler: scheduler.clone(),
                manifest: manifest_arc.clone(),
                tracker: tracker.clone(),
                state_dir: config.state_dir.clone(),
                workers: config.workers_per_peer.max(1),
                events: events.cloned(),
            };

            let writer_slot = Arc::new(Mutex::new(Some(conn.writer)));
            peer_writers.push(writer_slot.clone());

            let handle =
                tokio::spawn(
                    async move { run_peer_pull_worker(conn.reader, writer_slot, ctx).await },
                );
            peer_handles.push(handle);
        }

        let mut last_err: Option<DropshipError> = None;
        for handle in peer_handles {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => last_err = Some(e),
                Err(e) => last_err = Some(DropshipError::Protocol(format!("peer task panic: {e}"))),
            }
        }

        if !scheduler.lock().await.is_done() {
            let mut m = manifest_arc.lock().await;
            m.state = TransferState::Paused;
            m.touch();
            save_manifest(&config.state_dir, &m).await?;
            return Err(last_err.unwrap_or_else(|| DropshipError::ConnectionFailed {
                attempts: peer_count as u32,
                reason: "all peers disconnected before transfer completed".to_owned(),
            }));
        }

        for w_slot in peer_writers {
            if let Some(mut w) = w_slot.lock().await.take() {
                let _ = w
                    .write_message(&Message::TransferComplete(TransferComplete {
                        transfer_id: info.transfer_id.clone(),
                        file_hash: info.file_hash.clone(),
                    }))
                    .await;
            }
        }
    } else {
        for (_addr, mut conn, _) in connected {
            let _ = conn
                .writer
                .write_message(&Message::TransferComplete(TransferComplete {
                    transfer_id: info.transfer_id.clone(),
                    file_hash: info.file_hash.clone(),
                }))
                .await;
        }
    }

    let mut final_manifest = manifest_arc.lock().await;
    let output_path = reassemble_and_verify(
        &config.state_dir,
        &final_manifest,
        &config.output_dir,
        config.overwrite,
    )
    .await?;
    final_manifest.state = TransferState::Completed;
    final_manifest.destination_path = Some(output_path.clone());
    final_manifest.touch();
    save_manifest(&config.state_dir, &final_manifest).await?;
    let _ = cleanup_chunks(&config.state_dir, &info.transfer_id, info.total_chunks).await;

    let elapsed_secs = start.elapsed().as_secs_f64();
    let snap = tracker.lock().await.snapshot();
    if let Some(tx) = events {
        let _ = tx.send(TransferEvent::TransferCompleted {
            transfer_id: info.transfer_id.clone(),
            output_path: Some(output_path.clone()),
            elapsed_secs,
            avg_speed_bytes_per_sec: snap.speed_bytes_per_sec,
        });
    }

    Ok(ReceiveSummary {
        transfer_id: info.transfer_id,
        filename: info.filename,
        output_path,
        file_size: info.file_size,
        total_chunks: info.total_chunks,
        file_hash: info.file_hash,
        resumed_chunks,
        elapsed_secs,
        avg_speed_bytes_per_sec: snap.speed_bytes_per_sec,
    })
}

async fn run_peer_pull_worker(
    mut reader: EncryptedReader,
    writer_slot: Arc<Mutex<Option<EncryptedWriter>>>,
    ctx: PullWorkerContext,
) -> Result<()> {
    let PullWorkerContext {
        info,
        scheduler,
        manifest,
        tracker,
        state_dir,
        workers,
        events,
    } = ctx;
    let mut local_in_flight: HashSet<u64> = HashSet::new();

    // Fill initial pipeline
    while local_in_flight.len() < workers {
        let next = scheduler.lock().await.take_next();
        match next {
            Some(chunk_id) => {
                local_in_flight.insert(chunk_id);
                let mut guard = writer_slot.lock().await;
                if let Some(w) = guard.as_mut() {
                    if let Err(err) = w
                        .write_message(&Message::ChunkRequest(ChunkRequest {
                            transfer_id: info.transfer_id.clone(),
                            chunk_id,
                        }))
                        .await
                    {
                        requeue_all(&scheduler, &mut local_in_flight).await;
                        return Err(err);
                    }
                }
            }
            None => break,
        }
    }

    while !local_in_flight.is_empty() {
        let msg = match reader.read_message().await {
            Ok(m) => m,
            Err(err) => {
                requeue_all(&scheduler, &mut local_in_flight).await;
                return Err(err);
            }
        };

        match msg {
            Message::ChunkData(chunk) => {
                if chunk.transfer_id != info.transfer_id || !local_in_flight.remove(&chunk.chunk_id)
                {
                    requeue_all(&scheduler, &mut local_in_flight).await;
                    return Err(DropshipError::Security(
                        "peer sent unexpected chunk".to_owned(),
                    ));
                }

                let expected_len = match info.expected_chunk_len(chunk.chunk_id) {
                    Ok(l) => l,
                    Err(e) => {
                        scheduler.lock().await.requeue(chunk.chunk_id);
                        requeue_all(&scheduler, &mut local_in_flight).await;
                        return Err(e);
                    }
                };
                let actual_hash = sha256_hex(&chunk.payload);
                if chunk.payload.len() != expected_len || actual_hash != chunk.chunk_hash {
                    scheduler.lock().await.requeue(chunk.chunk_id);
                    requeue_all(&scheduler, &mut local_in_flight).await;
                    return Err(DropshipError::Integrity(format!(
                        "peer delivered corrupt chunk {}",
                        chunk.chunk_id
                    )));
                }

                write_chunk_atomic(
                    &state_dir,
                    &info.transfer_id,
                    chunk.chunk_id,
                    &chunk.payload,
                )
                .await?;

                {
                    let mut m = manifest.lock().await;
                    m.completed_chunks.insert(chunk.chunk_id);
                    m.chunk_hashes.insert(chunk.chunk_id, actual_hash);
                    m.touch();
                    if info.total_chunks <= 256 || m.completed_chunks.len() % 4 == 0 {
                        save_manifest(&state_dir, &m).await?;
                    }
                }

                scheduler.lock().await.mark_completed(chunk.chunk_id);

                {
                    let mut t = tracker.lock().await;
                    t.record_chunk(expected_len as u64);
                    if let Some(ref tx) = events {
                        let _ = tx.send(t.to_event());
                    }
                }

                if let Some(w) = writer_slot.lock().await.as_mut() {
                    let _ = w
                        .write_message(&Message::ChunkAck(ChunkAck {
                            transfer_id: info.transfer_id.clone(),
                            chunk_id: chunk.chunk_id,
                            accepted: true,
                            error: None,
                        }))
                        .await;
                }

                while local_in_flight.len() < workers {
                    let next = scheduler.lock().await.take_next();
                    match next {
                        Some(chunk_id) => {
                            local_in_flight.insert(chunk_id);
                            if let Some(w) = writer_slot.lock().await.as_mut() {
                                if let Err(err) = w
                                    .write_message(&Message::ChunkRequest(ChunkRequest {
                                        transfer_id: info.transfer_id.clone(),
                                        chunk_id,
                                    }))
                                    .await
                                {
                                    requeue_all(&scheduler, &mut local_in_flight).await;
                                    return Err(err);
                                }
                            }
                        }
                        None => break,
                    }
                }
            }
            Message::TransferError(err) => {
                requeue_all(&scheduler, &mut local_in_flight).await;
                return Err(DropshipError::RemoteTransfer {
                    code: err.code,
                    message: err.message,
                });
            }
            _ => {}
        }
    }

    let _ = writer_slot;
    let _ = mpsc::channel::<ChunkData>(1);
    Ok(())
}

async fn requeue_all(scheduler: &Arc<Mutex<ChunkScheduler>>, local_in_flight: &mut HashSet<u64>) {
    let mut s = scheduler.lock().await;
    for chunk_id in local_in_flight.drain() {
        s.requeue(chunk_id);
    }
}

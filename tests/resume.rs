use std::time::Duration;

use dropship::network::RetryPolicy;
use dropship::transfer::chunk::{build_file_info, sha256_hex};
use dropship::transfer::manifest::{
    chunk_path, load_manifest, save_manifest, write_chunk_atomic, TransferManifest, TransferState,
};
use dropship::transfer::progress::TransferEvent;
use dropship::{TransferConfig, TransferManager};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::watch;

async fn run_interrupt_and_resume_at_fraction(fraction: f64) {
    let tmp = tempdir().unwrap();
    let chunk_size = 16 * 1024;
    let total_chunks = 20u64;
    let payload: Vec<u8> = (0..(chunk_size * total_chunks as usize))
        .map(|i| (i * 7 % 256) as u8)
        .collect();
    let src_path = tmp.path().join("resumable.bin");
    tokio::fs::write(&src_path, &payload).await.unwrap();

    let recv_state = tmp.path().join("recv-state");
    let send_state = tmp.path().join("send-state");
    let recv_dir = tmp.path().join("downloads");

    let recv_mgr = TransferManager::new(
        TransferConfig {
            state_dir: recv_state.clone(),
            output_dir: recv_dir.clone(),
            chunk_size,
            workers: 1,
            enable_discovery: false,
            overwrite: false,
            ..Default::default()
        },
        Some("recv"),
    )
    .await
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (tx_shut, rx_shut) = watch::channel(false);

    let mut recv_events = recv_mgr.subscribe();
    let h = tokio::spawn(async move { recv_mgr.listen_on(listener, vec![], rx_shut).await });

    let send_mgr_1 = TransferManager::new(
        TransferConfig {
            state_dir: send_state.clone(),
            output_dir: recv_dir.clone(),
            chunk_size,
            workers: 1,
            enable_discovery: false,
            retry_policy: RetryPolicy {
                max_retries: 0,
                ..Default::default()
            },
            ..Default::default()
        },
        Some("send-1"),
    )
    .await
    .unwrap();

    let target_stop = ((total_chunks as f64) * fraction).ceil() as u64;
    let src_clone = src_path.clone();
    let addr_clone = addr.clone();
    let mut send_handle =
        tokio::spawn(async move { send_mgr_1.send(&src_clone, &addr_clone).await });

    // Wait until receiver persists `target_stop` chunks, then abort the sender task (simulating kill)
    let reached;
    loop {
        tokio::select! {
            ev = recv_events.recv() => {
                if let Ok(TransferEvent::ChunkVerified { completed_chunks, .. }) = ev {
                    if completed_chunks >= target_stop {
                        reached = completed_chunks;
                        send_handle.abort();
                        break;
                    }
                }
            }
            res = &mut send_handle => {
                panic!("send_handle exited before reaching {target_stop}: {res:?}");
            }
        }
    }
    assert!(reached >= target_stop);
    let _ = send_handle.await;

    // Allow listener to persist paused state
    tokio::time::sleep(Duration::from_millis(50)).await;

    let info = build_file_info(&src_path, chunk_size).await.unwrap();
    let mid_manifest = load_manifest(&recv_state, &info.transfer_id)
        .await
        .unwrap()
        .unwrap();
    assert!(!mid_manifest.completed_chunks.is_empty());
    assert!(mid_manifest.completed_chunks.len() < total_chunks as usize);

    // Restart sender and verify it resumes and transfers ONLY missing chunks
    let send_mgr_2 = TransferManager::new(
        TransferConfig {
            state_dir: send_state,
            output_dir: recv_dir.clone(),
            chunk_size,
            workers: 4,
            enable_discovery: false,
            ..Default::default()
        },
        Some("send-2"),
    )
    .await
    .unwrap();

    let summary = send_mgr_2.send(&src_path, &addr).await.unwrap();
    assert!(
        summary.chunks_sent_this_session < total_chunks,
        "expected resume to skip existing chunks, sent {} of {total_chunks}",
        summary.chunks_sent_this_session
    );

    let out = tokio::fs::read(recv_dir.join("resumable.bin"))
        .await
        .unwrap();
    assert_eq!(out, payload);
    assert_eq!(sha256_hex(&out), info.file_hash);

    let _ = tx_shut.send(true);
    let _ = h.await;
}

#[tokio::test]
async fn resumes_after_interruption_at_10_50_and_90_percent() {
    run_interrupt_and_resume_at_fraction(0.10).await;
    run_interrupt_and_resume_at_fraction(0.50).await;
    run_interrupt_and_resume_at_fraction(0.90).await;
}

#[tokio::test]
async fn detects_corrupt_deleted_chunks_and_modified_manifest_on_resume() {
    let tmp = tempdir().unwrap();
    let chunk_size = 1024;
    let payload: Vec<u8> = (0..(chunk_size * 6)).map(|i| (i % 255) as u8).collect();
    let src_path = tmp.path().join("repair.bin");
    tokio::fs::write(&src_path, &payload).await.unwrap();

    let info = build_file_info(&src_path, chunk_size).await.unwrap();
    let recv_state = tmp.path().join("recv-state");
    let recv_dir = tmp.path().join("downloads");

    // Pre-populate 4 chunks, then corrupt chunk 1, delete chunk 2, and falsify manifest for chunk 5
    let mut manifest = TransferManifest::new_receive(&info, &recv_dir).unwrap();
    for cid in 0..4u64 {
        let slice = &payload[(cid as usize * chunk_size)..((cid as usize + 1) * chunk_size)];
        write_chunk_atomic(&recv_state, &info.transfer_id, cid, slice)
            .await
            .unwrap();
        manifest.completed_chunks.insert(cid);
        manifest.chunk_hashes.insert(cid, sha256_hex(slice));
    }
    // Falsified manifest entry for chunk 5 (file doesn't exist on disk)
    manifest.completed_chunks.insert(5);
    manifest.state = TransferState::Paused;
    save_manifest(&recv_state, &manifest).await.unwrap();

    // Corrupt chunk 1 and delete chunk 2
    tokio::fs::write(
        chunk_path(&recv_state, &info.transfer_id, 1).unwrap(),
        vec![0xff; chunk_size],
    )
    .await
    .unwrap();
    tokio::fs::remove_file(chunk_path(&recv_state, &info.transfer_id, 2).unwrap())
        .await
        .unwrap();

    let recv_mgr = TransferManager::new(
        TransferConfig {
            state_dir: recv_state,
            output_dir: recv_dir.clone(),
            chunk_size,
            workers: 2,
            enable_discovery: false,
            ..Default::default()
        },
        Some("recv"),
    )
    .await
    .unwrap();

    let send_mgr = TransferManager::new(
        TransferConfig {
            state_dir: tmp.path().join("send-state"),
            output_dir: recv_dir.clone(),
            chunk_size,
            workers: 2,
            enable_discovery: false,
            ..Default::default()
        },
        Some("send"),
    )
    .await
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (tx_shut, rx_shut) = watch::channel(false);
    let h = tokio::spawn(async move { recv_mgr.listen_on(listener, vec![], rx_shut).await });

    // Only chunks 0 and 3 remain valid; chunks 1, 2, 4, 5 (4 chunks) must be transferred
    let summary = send_mgr.send(&src_path, &addr).await.unwrap();
    assert_eq!(summary.chunks_sent_this_session, 4);

    let out = tokio::fs::read(recv_dir.join("repair.bin")).await.unwrap();
    assert_eq!(out, payload);

    let _ = tx_shut.send(true);
    let _ = h.await;
}

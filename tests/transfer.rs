use std::path::PathBuf;
use std::time::Duration;

use dropship::error::DropshipError;
use dropship::transfer::chunk::{build_file_info, sha256_hex};
use dropship::{TransferConfig, TransferManager};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::watch;

async fn transfer_roundtrip(filename: &str, payload: &[u8], chunk_size: usize, workers: usize) {
    let tmp = tempdir().unwrap();
    let src_path = tmp.path().join(filename);
    tokio::fs::write(&src_path, payload).await.unwrap();

    let recv_dir = tmp.path().join("downloads");
    let recv_mgr = TransferManager::new(
        TransferConfig {
            state_dir: tmp.path().join("recv-state"),
            output_dir: recv_dir.clone(),
            chunk_size,
            workers,
            enable_discovery: false,
            overwrite: false,
            ..Default::default()
        },
        Some("receiver"),
    )
    .await
    .unwrap();

    let send_mgr = TransferManager::new(
        TransferConfig {
            state_dir: tmp.path().join("send-state"),
            output_dir: recv_dir.clone(),
            chunk_size,
            workers,
            enable_discovery: false,
            overwrite: false,
            ..Default::default()
        },
        Some("sender"),
    )
    .await
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (tx_shut, rx_shut) = watch::channel(false);
    let h = tokio::spawn(async move { recv_mgr.listen_on(listener, vec![], rx_shut).await });

    let summary = send_mgr.send(&src_path, &addr).await.unwrap();
    assert_eq!(summary.file_size, payload.len() as u64);

    let dest_path = recv_dir.join(filename);
    let received = tokio::fs::read(&dest_path).await.unwrap();
    assert_eq!(received, payload);
    assert_eq!(sha256_hex(&received), summary.file_hash);

    let _ = tx_shut.send(true);
    let _ = h.await;
}

#[tokio::test]
async fn transfers_tiny_empty_binary_large_and_unicode_files() {
    // Empty file
    transfer_roundtrip("empty.bin", b"", 1024, 4).await;

    // Tiny file
    transfer_roundtrip("hello.txt", b"hello dropship!", 1024, 4).await;

    // Binary multi-chunk out-of-order stress
    let binary: Vec<u8> = (0..150_000).map(|i| ((i * 17) ^ (i >> 3)) as u8).collect();
    transfer_roundtrip("binary.dat", &binary, 8192, 8).await;

    // Larger multi-megabyte streaming transfer (6 MiB across 24 chunks)
    let large: Vec<u8> = (0..(6 * 1024 * 1024)).map(|i| (i % 251) as u8).collect();
    transfer_roundtrip("large.bin", &large, 256 * 1024, 4).await;

    // Unicode filename
    transfer_roundtrip("résumé-日本語-🚀.txt", b"unicode filename payload", 1024, 2).await;
}

#[tokio::test]
async fn refuses_to_overwrite_existing_file_without_overwrite_flag() {
    let tmp = tempdir().unwrap();
    let src_path = tmp.path().join("secret.txt");
    tokio::fs::write(&src_path, b"new content").await.unwrap();

    let recv_dir = tmp.path().join("downloads");
    tokio::fs::create_dir_all(&recv_dir).await.unwrap();
    tokio::fs::write(recv_dir.join("secret.txt"), b"existing content")
        .await
        .unwrap();

    let recv_mgr = TransferManager::new(
        TransferConfig {
            state_dir: tmp.path().join("recv-state"),
            output_dir: recv_dir.clone(),
            chunk_size: 1024,
            workers: 2,
            enable_discovery: false,
            overwrite: false,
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
            chunk_size: 1024,
            workers: 2,
            enable_discovery: false,
            overwrite: false,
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

    let err = send_mgr.send(&src_path, &addr).await.unwrap_err();
    assert!(matches!(
        err,
        DropshipError::Security(_)
            | DropshipError::RemoteTransfer { .. }
            | DropshipError::ConnectionFailed { .. }
    ));

    // Existing file must remain untouched
    assert_eq!(
        tokio::fs::read(recv_dir.join("secret.txt")).await.unwrap(),
        b"existing content"
    );

    let _ = tx_shut.send(true);
    let _ = h.await;
}

#[tokio::test]
async fn multi_peer_parallel_download_from_three_peers() {
    let tmp = tempdir().unwrap();
    let src_path = tmp.path().join("shared-movie.bin");
    let payload: Vec<u8> = (0..512_000).map(|i| (i * 13 % 256) as u8).collect();
    tokio::fs::write(&src_path, &payload).await.unwrap();

    let chunk_size = 32 * 1024;
    let info = build_file_info(&src_path, chunk_size).await.unwrap();

    let mut peer_addrs = Vec::new();
    let mut shut_txs = Vec::new();
    let mut handles = Vec::new();

    for i in 0..3 {
        let mgr = TransferManager::new(
            TransferConfig {
                state_dir: tmp.path().join(format!("peer-state-{i}")),
                output_dir: tmp.path().join(format!("peer-out-{i}")),
                chunk_size,
                workers: 4,
                enable_discovery: false,
                ..Default::default()
            },
            Some(&format!("seeder-{i}")),
        )
        .await
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        peer_addrs.push(listener.local_addr().unwrap().to_string());
        let (tx, rx) = watch::channel(false);
        shut_txs.push(tx);
        let shared = vec![src_path.clone()];
        handles.push(tokio::spawn(async move {
            mgr.listen_on(listener, shared, rx).await
        }));
    }

    let recv_dir = tmp.path().join("leech-downloads");
    let leech = TransferManager::new(
        TransferConfig {
            state_dir: tmp.path().join("leech-state"),
            output_dir: recv_dir.clone(),
            chunk_size,
            workers: 2,
            enable_discovery: false,
            ..Default::default()
        },
        Some("leech"),
    )
    .await
    .unwrap();

    let summary = leech.receive(&info.transfer_id, &peer_addrs).await.unwrap();
    assert_eq!(summary.file_hash, info.file_hash);
    let downloaded = tokio::fs::read(&summary.output_path).await.unwrap();
    assert_eq!(downloaded, payload);

    for tx in shut_txs {
        let _ = tx.send(true);
    }
    for h in handles {
        let _ = h.await;
    }
}

#[tokio::test]
async fn lan_discovery_finds_peer_and_transfers_by_name() {
    let tmp = tempdir().unwrap();
    let src_path = tmp.path().join("discovered.txt");
    tokio::fs::write(&src_path, b"found via udp discovery!")
        .await
        .unwrap();

    // Allocate an ephemeral UDP port for isolated discovery testing
    let probe_udp = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let discovery_port = probe_udp.local_addr().unwrap().port();
    drop(probe_udp);

    let recv_dir = tmp.path().join("downloads");
    let recv_mgr = TransferManager::new(
        TransferConfig {
            state_dir: tmp.path().join("recv-state"),
            output_dir: recv_dir.clone(),
            chunk_size: 1024,
            workers: 2,
            discovery_port,
            enable_discovery: true,
            ..Default::default()
        },
        Some("macbook-test-peer"),
    )
    .await
    .unwrap();

    let send_mgr = TransferManager::new(
        TransferConfig {
            state_dir: tmp.path().join("send-state"),
            output_dir: PathBuf::from("./unused"),
            chunk_size: 1024,
            workers: 2,
            discovery_port,
            enable_discovery: false,
            ..Default::default()
        },
        Some("sender-peer"),
    )
    .await
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (tx_shut, rx_shut) = watch::channel(false);
    let h = tokio::spawn(async move { recv_mgr.listen_on(listener, vec![], rx_shut).await });

    // Give announcer a moment to start and verify `discover_peers` finds it
    let peers = send_mgr
        .discover_peers(Duration::from_secs(2))
        .await
        .unwrap();
    assert!(
        peers.iter().any(|p| p.peer_name == "macbook-test-peer"),
        "expected macbook-test-peer in {peers:?}"
    );

    // Transfer directly by peer name instead of IP:port!
    let summary = send_mgr.send(&src_path, "macbook-test-peer").await.unwrap();
    assert_eq!(summary.filename, "discovered.txt");
    assert_eq!(
        tokio::fs::read(recv_dir.join("discovered.txt"))
            .await
            .unwrap(),
        b"found via udp discovery!"
    );

    let _ = tx_shut.send(true);
    let _ = h.await;
}

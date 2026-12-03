use std::time::Duration;

use dropship::crypto::PeerIdentity;
use dropship::error::DropshipError;
use dropship::network::{PeerConnection, RetryPolicy};
use dropship::protocol::{ChunkData, FileInfo, Message, ResumeState};
use dropship::transfer::chunk::{build_file_info, sha256_hex};
use dropship::{TransferConfig, TransferManager};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::watch;

#[tokio::test]
async fn dead_peer_stops_after_bounded_retries() {
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = probe.local_addr().unwrap().to_string();
    drop(probe);

    let id = PeerIdentity::generate("client");
    let policy = RetryPolicy {
        connect_timeout: Duration::from_millis(200),
        io_timeout: Duration::from_secs(1),
        max_retries: 2,
        initial_backoff: Duration::from_millis(20),
        max_backoff: Duration::from_millis(50),
    };

    let err = PeerConnection::connect(&dead_addr, &id, &policy)
        .await
        .err()
        .expect("dead peer must fail");
    assert!(matches!(
        err,
        DropshipError::ConnectionFailed { attempts: 3, .. }
    ));
}

#[tokio::test]
async fn recovers_when_receiver_restarts_mid_transfer() {
    let tmp = tempdir().unwrap();
    let payload: Vec<u8> = (0..(128 * 1024)).map(|i| (i % 251) as u8).collect();
    let src_path = tmp.path().join("recover.bin");
    tokio::fs::write(&src_path, &payload).await.unwrap();

    let recv_state = tmp.path().join("recv-state");
    let send_state = tmp.path().join("send-state");
    let recv_dir = tmp.path().join("downloads");

    // Bind a fixed local port so receiver can restart on the exact same address
    let listener1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener1.local_addr().unwrap();
    let addr_str = addr.to_string();

    let recv_mgr1 = TransferManager::new(
        TransferConfig {
            state_dir: recv_state.clone(),
            output_dir: recv_dir.clone(),
            chunk_size: 16 * 1024,
            workers: 1,
            enable_discovery: false,
            ..Default::default()
        },
        Some("recv-1"),
    )
    .await
    .unwrap();

    let (tx1, rx1) = watch::channel(false);
    let mut ev1 = recv_mgr1.subscribe();
    let h1 = tokio::spawn(async move { recv_mgr1.listen_on(listener1, vec![], rx1).await });

    let send_mgr = TransferManager::new(
        TransferConfig {
            state_dir: send_state,
            output_dir: recv_dir.clone(),
            chunk_size: 16 * 1024,
            workers: 2,
            enable_discovery: false,
            retry_policy: RetryPolicy {
                connect_timeout: Duration::from_secs(1),
                io_timeout: Duration::from_secs(2),
                max_retries: 6,
                initial_backoff: Duration::from_millis(100),
                max_backoff: Duration::from_millis(400),
            },
            ..Default::default()
        },
        Some("sender"),
    )
    .await
    .unwrap();

    let src_clone = src_path.clone();
    let addr_clone = addr_str.clone();
    let mut send_task = tokio::spawn(async move { send_mgr.send(&src_clone, &addr_clone).await });

    // Wait for 3 chunks, then abruptly abort the receiver listener!
    let mut interrupted = false;
    loop {
        tokio::select! {
            ev = ev1.recv() => {
                match ev {
                    Ok(dropship::transfer::progress::TransferEvent::ChunkVerified {
                        completed_chunks, ..
                    }) if completed_chunks >= 3 => {
                        let _ = tx1.send(true);
                        h1.abort();
                        interrupted = true;
                        break;
                    }
                    Err(_) => break,
                    _ => {}
                }
            }
            res = &mut send_task => {
                panic!("send_task exited unexpectedly before interruption: {res:?}");
            }
        }
    }
    assert!(interrupted);
    let _ = h1.await;

    // Brief outage before receiver comes back online on the same port
    tokio::time::sleep(Duration::from_millis(250)).await;
    let listener2 = TcpListener::bind(addr).await.unwrap();
    let recv_mgr2 = TransferManager::new(
        TransferConfig {
            state_dir: recv_state,
            output_dir: recv_dir.clone(),
            chunk_size: 16 * 1024,
            workers: 2,
            enable_discovery: false,
            ..Default::default()
        },
        Some("recv-2"),
    )
    .await
    .unwrap();
    let (tx2, rx2) = watch::channel(false);
    let h2 = tokio::spawn(async move { recv_mgr2.listen_on(listener2, vec![], rx2).await });

    // Sender automatically reconnects and completes!
    let summary = send_task.await.unwrap().unwrap();
    assert_eq!(summary.file_size, payload.len() as u64);
    assert_eq!(
        tokio::fs::read(recv_dir.join("recover.bin")).await.unwrap(),
        payload
    );

    let _ = tx2.send(true);
    let _ = h2.await;
}

#[tokio::test]
async fn rejects_tampered_chunk_from_malicious_sender() {
    let tmp = tempdir().unwrap();
    let recv_dir = tmp.path().join("downloads");
    let recv_mgr = TransferManager::new(
        TransferConfig {
            state_dir: tmp.path().join("recv-state"),
            output_dir: recv_dir.clone(),
            chunk_size: 16,
            workers: 1,
            enable_discovery: false,
            ..Default::default()
        },
        Some("recv"),
    )
    .await
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (tx, rx) = watch::channel(false);
    let h = tokio::spawn(async move { recv_mgr.listen_on(listener, vec![], rx).await });

    let malicious_id = PeerIdentity::generate("mallory");
    let mut conn = PeerConnection::connect(&addr, &malicious_id, &RetryPolicy::default())
        .await
        .unwrap();

    let real_data = b"authentic-bytes!";
    let info = FileInfo {
        transfer_id: "tx-tamper-test".to_owned(),
        filename: "tamper.bin".to_owned(),
        file_size: real_data.len() as u64,
        chunk_size: 16,
        total_chunks: 1,
        file_hash: sha256_hex(real_data),
    };
    conn.writer
        .write_message(&Message::FileInfo(info))
        .await
        .unwrap();
    assert!(matches!(
        conn.reader.read_message().await.unwrap(),
        Message::ResumeState(ResumeState { .. })
    ));
    assert!(matches!(
        conn.reader.read_message().await.unwrap(),
        Message::ChunkRequest(_)
    ));

    // Send modified payload claiming the real hash!
    conn.writer
        .write_message(&Message::ChunkData(ChunkData {
            transfer_id: "tx-tamper-test".to_owned(),
            chunk_id: 0,
            chunk_hash: sha256_hex(real_data),
            payload: b"tampered-bytes!!".to_vec(),
        }))
        .await
        .unwrap();

    let ack = conn.reader.read_message().await.unwrap();
    match ack {
        Message::ChunkAck(a) => assert!(!a.accepted),
        other => panic!("expected rejected ChunkAck, got {other:?}"),
    }
    assert!(!recv_dir.join("tamper.bin").exists());

    let _ = tx.send(true);
    let _ = h.await;
}

#[tokio::test]
async fn multi_peer_survives_one_peer_disconnecting_mid_transfer() {
    let tmp = tempdir().unwrap();
    let src_path = tmp.path().join("resilient.bin");
    let payload: Vec<u8> = (0..256_000).map(|i| (i * 11 % 256) as u8).collect();
    tokio::fs::write(&src_path, &payload).await.unwrap();

    let chunk_size = 16 * 1024;
    let info = build_file_info(&src_path, chunk_size).await.unwrap();

    // Healthy seeder peer
    let healthy_mgr = TransferManager::new(
        TransferConfig {
            state_dir: tmp.path().join("healthy-state"),
            output_dir: tmp.path().join("healthy-out"),
            chunk_size,
            workers: 4,
            enable_discovery: false,
            ..Default::default()
        },
        Some("healthy-peer"),
    )
    .await
    .unwrap();
    let healthy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let healthy_addr = healthy_listener.local_addr().unwrap().to_string();
    let (tx_h, rx_h) = watch::channel(false);
    let src_clone = src_path.clone();
    let h_task = tokio::spawn(async move {
        healthy_mgr
            .listen_on(healthy_listener, vec![src_clone], rx_h)
            .await
    });

    // Flaky seeder peer: serves FileInfo + 1 chunk, then drops connection abruptly!
    let flaky_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flaky_addr = flaky_listener.local_addr().unwrap().to_string();
    let flaky_info = info.clone();
    let flaky_payload = payload.clone();
    let flaky_task = tokio::spawn(async move {
        let (stream, _) = flaky_listener.accept().await.unwrap();
        let id = PeerIdentity::generate("flaky");
        let mut conn = PeerConnection::accept(stream, &id, Duration::from_secs(5))
            .await
            .unwrap();
        if let Message::PullRequest(_) = conn.reader.read_message().await.unwrap() {
            conn.writer
                .write_message(&Message::FileInfo(flaky_info.clone()))
                .await
                .unwrap();
            if let Ok(Message::ChunkRequest(req)) = conn.reader.read_message().await {
                let start = (req.chunk_id * chunk_size as u64) as usize;
                let end = (start + chunk_size).min(flaky_payload.len());
                let slice = &flaky_payload[start..end];
                let _ = conn
                    .writer
                    .write_message(&Message::ChunkData(ChunkData {
                        transfer_id: flaky_info.transfer_id,
                        chunk_id: req.chunk_id,
                        chunk_hash: sha256_hex(slice),
                        payload: slice.to_vec(),
                    }))
                    .await;
            }
            // Drop socket abruptly without serving more chunks!
        }
    });

    let recv_dir = tmp.path().join("downloads");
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

    let summary = leech
        .receive(&info.transfer_id, &[healthy_addr, flaky_addr])
        .await
        .unwrap();
    assert_eq!(
        tokio::fs::read(&summary.output_path).await.unwrap(),
        payload
    );

    let _ = tx_h.send(true);
    let _ = h_task.await;
    let _ = flaky_task.await;
}

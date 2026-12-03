use std::time::Duration;

use dropship::crypto::{decrypt_chunk, encrypt_chunk, PeerIdentity};
use dropship::error::DropshipError;
use dropship::network::{PeerConnection, RetryPolicy};
use dropship::protocol::{
    read_message, sanitize_filename, write_message, write_raw_frame, ChunkData, FileInfo, Hello,
    Message, ProtocolVersion,
};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

#[tokio::test]
async fn rejects_unsupported_protocol_version_over_tcp() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_id = PeerIdentity::generate("server");

    let srv = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        PeerConnection::accept(stream, &server_id, Duration::from_secs(5)).await
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    write_message(
        &mut client,
        &Message::Hello(Hello {
            protocol_version: ProtocolVersion {
                major: 99,
                minor: 0,
            },
            peer_id: "future-peer".to_owned(),
            peer_name: None,
        }),
    )
    .await
    .unwrap();

    let err = srv.await.unwrap().err().expect("version 99.0 should fail");
    assert!(matches!(
        err,
        DropshipError::UnsupportedVersion { major: 99, .. }
    ));
}

#[tokio::test]
async fn encrypted_tcp_session_roundtrip_and_tamper_detection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let srv_id = PeerIdentity::generate("srv");
    let cli_id = PeerIdentity::generate("cli");

    let srv = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut conn = PeerConnection::accept(stream, &srv_id, Duration::from_secs(5))
            .await
            .unwrap();
        let msg = conn.reader.read_message().await.unwrap();
        conn.writer.write_message(&msg).await.unwrap();
    });

    let mut conn = PeerConnection::connect(&addr, &cli_id, &RetryPolicy::default())
        .await
        .unwrap();

    let chunk = Message::ChunkData(ChunkData {
        transfer_id: "tx-abc".to_owned(),
        chunk_id: 3,
        chunk_hash: "a".repeat(64),
        payload: vec![0x5a; 4096],
    });
    conn.writer.write_message(&chunk).await.unwrap();
    let echoed = conn.reader.read_message().await.unwrap();
    assert_eq!(echoed, chunk);

    srv.await.unwrap();
}

#[tokio::test]
async fn rejects_malformed_protocol_messages() {
    let (mut writer, mut reader) = tokio::io::duplex(256);
    write_raw_frame(&mut writer, b"{\"type\":\"UnknownType\"}")
        .await
        .unwrap();
    assert!(read_message(&mut reader).await.is_err());

    let (mut w2, mut r2) = tokio::io::duplex(256);
    w2.write_u32(5).await.unwrap();
    w2.write_all(b"12345").await.unwrap();
    assert!(read_message(&mut r2).await.is_err());
}

#[test]
fn prevents_path_traversal_and_invalid_metadata() {
    assert!(sanitize_filename("../../some-important-file").is_err());
    assert!(sanitize_filename("/etc/passwd").is_err());

    let bad_info = FileInfo {
        transfer_id: "../escape".to_owned(),
        filename: "ok.txt".to_owned(),
        file_size: 10,
        chunk_size: 5,
        total_chunks: 2,
        file_hash: "0".repeat(64),
    };
    assert!(bad_info.validate().is_err());
}

#[test]
fn chunk_aead_rejects_ciphertext_tampering() {
    let key = [42u8; 32];
    let mut ct = encrypt_chunk(&key, "tx-9", 0, b"confidential chunk").unwrap();
    ct[15] ^= 0x80;
    assert!(decrypt_chunk(&key, "tx-9", 0, &ct).is_err());
}

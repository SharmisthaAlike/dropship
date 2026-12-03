use std::path::PathBuf;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::crypto::PeerIdentity;
use crate::error::Result;
use crate::network::{PeerConnection, RetryPolicy};
use crate::protocol::Message;
use crate::transfer::chunk::{build_file_info, DEFAULT_CHUNK_SIZE};
use crate::transfer::{TransferConfig, TransferManager};

#[derive(Debug, Clone)]
pub struct BenchmarkRow {
    pub workers: usize,
    pub throughput_mb_s: f64,
    pub elapsed_secs: f64,
    pub setup_latency_ms: f64,
    pub chunk_latency_ms: f64,
    pub rss_mb: f64,
}

#[derive(Debug, Clone)]
pub struct BenchmarkReport {
    pub payload_size_mb: usize,
    pub chunk_size_bytes: usize,
    pub rows: Vec<BenchmarkRow>,
    pub resume_time_ms: f64,
}

struct TempBenchDir(PathBuf);

impl TempBenchDir {
    fn new() -> Result<Self> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let path =
            std::env::temp_dir().join(format!("dropship-bench-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&path)?;
        Ok(Self(path))
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempBenchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Runs end-to-end encrypted loopback transfer benchmarks across the requested worker counts
/// plus connection setup, chunk RTT, and resume recovery latency measurements.
pub async fn run_benchmarks(
    payload_size_mb: usize,
    worker_counts: &[usize],
    chunk_size: usize,
) -> Result<BenchmarkReport> {
    let tmp = TempBenchDir::new()?;
    let payload_bytes = payload_size_mb.max(1) * 1024 * 1024;
    let src_path = tmp.path().join("bench-payload.bin");

    // Deterministic non-zero test payload
    let mut pattern = Vec::with_capacity(payload_bytes);
    for i in 0..payload_bytes {
        pattern.push((i.wrapping_mul(31) ^ (i >> 8)) as u8);
    }
    tokio::fs::write(&src_path, &pattern).await?;

    let mut rows = Vec::with_capacity(worker_counts.len());
    for (idx, &workers) in worker_counts.iter().enumerate() {
        let run_dir = tmp.path().join(format!("run-{idx}-{workers}"));
        let recv_state = run_dir.join("recv-state");
        let send_state = run_dir.join("send-state");
        let out_dir = run_dir.join("out");

        let recv_mgr = TransferManager::new(
            TransferConfig {
                state_dir: recv_state,
                output_dir: out_dir.clone(),
                chunk_size,
                workers,
                enable_discovery: false,
                overwrite: true,
                ..Default::default()
            },
            Some("bench-recv"),
        )
        .await?;

        let send_mgr = TransferManager::new(
            TransferConfig {
                state_dir: send_state,
                output_dir: out_dir.clone(),
                chunk_size,
                workers,
                enable_discovery: false,
                overwrite: true,
                ..Default::default()
            },
            Some("bench-send"),
        )
        .await?;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?.to_string();
        let (tx_shut, rx_shut) = watch::channel(false);

        let listen_task =
            tokio::spawn(async move { recv_mgr.listen_on(listener, vec![], rx_shut).await });

        let setup_latency_ms = measure_setup_and_rtt(&addr).await.unwrap_or(0.0);

        let t0 = Instant::now();
        let summary = send_mgr.send(&src_path, &addr).await?;
        let elapsed = t0.elapsed().as_secs_f64();

        let _ = tx_shut.send(true);
        let _ = listen_task.await;

        let throughput_mb_s = (payload_bytes as f64 / (1024.0 * 1024.0)) / elapsed.max(0.0001);
        let chunk_latency_ms = if summary.total_chunks > 0 {
            (elapsed * 1000.0) / summary.total_chunks as f64
        } else {
            0.0
        };
        let rss_mb = current_rss_mb();

        rows.push(BenchmarkRow {
            workers,
            throughput_mb_s,
            elapsed_secs: elapsed,
            setup_latency_ms,
            chunk_latency_ms,
            rss_mb,
        });
    }

    let resume_time_ms = measure_resume_latency(tmp.path(), &src_path, chunk_size).await?;

    Ok(BenchmarkReport {
        payload_size_mb,
        chunk_size_bytes: chunk_size,
        rows,
        resume_time_ms,
    })
}

async fn measure_setup_and_rtt(addr: &str) -> Result<f64> {
    let id = PeerIdentity::generate("bench-probe");
    let t0 = Instant::now();
    let mut conn = PeerConnection::connect(addr, &id, &RetryPolicy::default()).await?;
    let setup_ms = t0.elapsed().as_secs_f64() * 1000.0;
    // Close cleanly without sending FileInfo (listener drops probe connection cleanly)
    let _ = conn.writer.write_message(&Message::Ping(1)).await;
    Ok(setup_ms)
}

async fn measure_resume_latency(
    base: &std::path::Path,
    src_path: &std::path::Path,
    chunk_size: usize,
) -> Result<f64> {
    let info = build_file_info(src_path, chunk_size).await?;
    let resume_dir = base.join("resume-bench");
    let recv_state = resume_dir.join("recv-state");
    let send_state = resume_dir.join("send-state");
    let out_dir = resume_dir.join("out");

    // Pre-seed all but 1 chunk to measure resume overhead
    let mut manifest = crate::transfer::manifest::TransferManifest::new_receive(&info, &out_dir)?;
    let data = tokio::fs::read(src_path).await?;
    for cid in 0..info.total_chunks.saturating_sub(1) {
        let start = (cid * info.chunk_size) as usize;
        let end = ((cid + 1) * info.chunk_size).min(info.file_size) as usize;
        let slice = &data[start..end];
        crate::transfer::manifest::write_chunk_atomic(&recv_state, &info.transfer_id, cid, slice)
            .await?;
        manifest.completed_chunks.insert(cid);
        manifest
            .chunk_hashes
            .insert(cid, crate::transfer::chunk::sha256_hex(slice));
    }
    crate::transfer::manifest::save_manifest(&recv_state, &manifest).await?;

    let recv_mgr = TransferManager::new(
        TransferConfig {
            state_dir: recv_state,
            output_dir: out_dir.clone(),
            chunk_size,
            workers: 4,
            enable_discovery: false,
            overwrite: true,
            ..Default::default()
        },
        Some("bench-resume-recv"),
    )
    .await?;

    let send_mgr = TransferManager::new(
        TransferConfig {
            state_dir: send_state,
            output_dir: out_dir,
            chunk_size,
            workers: 4,
            enable_discovery: false,
            overwrite: true,
            ..Default::default()
        },
        Some("bench-resume-send"),
    )
    .await?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?.to_string();
    let (tx_shut, rx_shut) = watch::channel(false);
    let h = tokio::spawn(async move { recv_mgr.listen_on(listener, vec![], rx_shut).await });

    let t0 = Instant::now();
    send_mgr.send(src_path, &addr).await?;
    let resume_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let _ = tx_shut.send(true);
    let _ = h.await;
    Ok(resume_ms)
}

fn current_rss_mb() -> f64 {
    let pid = std::process::id().to_string();
    if let Ok(out) = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
    {
        if let Ok(s) = String::from_utf8(out.stdout) {
            if let Ok(kb) = s.trim().parse::<f64>() {
                return kb / 1024.0;
            }
        }
    }
    0.0
}

pub fn format_benchmark_report(report: &BenchmarkReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "DropShip Benchmark ({} MiB payload, {} KiB chunks)\n\n",
        report.payload_size_mb,
        report.chunk_size_bytes / 1024
    ));
    out.push_str("Workers | Throughput   | Setup Latency | Chunk Latency | Memory (RSS)\n");
    out.push_str("--------|--------------|---------------|---------------|-------------\n");
    for row in &report.rows {
        out.push_str(&format!(
            "{:<7} | {:>7.2} MB/s | {:>10.2} ms | {:>10.2} ms | {:>8.2} MB\n",
            row.workers,
            row.throughput_mb_s,
            row.setup_latency_ms,
            row.chunk_latency_ms,
            row.rss_mb
        ));
    }
    out.push_str(&format!(
        "\nResume recovery time (all but final chunk cached): {:.2} ms\n",
        report.resume_time_ms
    ));
    out
}

pub fn default_worker_matrix() -> Vec<usize> {
    vec![1, 2, 4, 8, 16]
}

pub const DEFAULT_BENCH_CHUNK_SIZE: usize = DEFAULT_CHUNK_SIZE;

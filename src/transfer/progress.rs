use std::path::PathBuf;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum TransferEvent {
    TransferStarted {
        transfer_id: String,
        filename: String,
        file_size: u64,
        total_chunks: u64,
    },
    TransferResumed {
        transfer_id: String,
        existing_chunks: u64,
        total_chunks: u64,
    },
    ChunkVerified {
        transfer_id: String,
        chunk_id: u64,
        chunk_bytes: u64,
        completed_chunks: u64,
        total_chunks: u64,
    },
    TransferProgress {
        transfer_id: String,
        filename: String,
        bytes_transferred: u64,
        total_bytes: u64,
        speed_bytes_per_sec: f64,
        eta_seconds: Option<u64>,
        completed_chunks: u64,
        total_chunks: u64,
        active_peers: usize,
    },
    TransferPaused {
        transfer_id: String,
        reason: String,
    },
    TransferCompleted {
        transfer_id: String,
        output_path: Option<PathBuf>,
        elapsed_secs: f64,
        avg_speed_bytes_per_sec: f64,
    },
    TransferFailed {
        transfer_id: String,
        error: String,
    },
}

pub type EventSender = broadcast::Sender<TransferEvent>;

#[derive(Debug, Clone)]
pub struct ProgressSnapshot {
    pub transfer_id: String,
    pub filename: String,
    pub bytes_transferred: u64,
    pub total_bytes: u64,
    pub completed_chunks: u64,
    pub total_chunks: u64,
    pub speed_bytes_per_sec: f64,
    pub eta_seconds: Option<u64>,
    pub active_peers: usize,
    pub percent: f64,
}

pub struct ProgressTracker {
    transfer_id: String,
    filename: String,
    start_time: Instant,
    total_bytes: u64,
    initial_bytes: u64,
    bytes_transferred: u64,
    completed_chunks: u64,
    total_chunks: u64,
    active_peers: usize,
}

impl ProgressTracker {
    pub fn new(
        transfer_id: String,
        filename: String,
        total_bytes: u64,
        initial_bytes: u64,
        completed_chunks: u64,
        total_chunks: u64,
        active_peers: usize,
    ) -> Self {
        Self {
            transfer_id,
            filename,
            start_time: Instant::now(),
            total_bytes,
            initial_bytes,
            bytes_transferred: initial_bytes,
            completed_chunks,
            total_chunks,
            active_peers,
        }
    }

    pub fn record_chunk(&mut self, chunk_bytes: u64) {
        self.bytes_transferred = self
            .bytes_transferred
            .saturating_add(chunk_bytes)
            .min(self.total_bytes);
        self.completed_chunks = self
            .completed_chunks
            .saturating_add(1)
            .min(self.total_chunks);
    }

    pub fn set_active_peers(&mut self, active_peers: usize) {
        self.active_peers = active_peers;
    }

    pub fn elapsed(&self) -> Duration {
        self.start_time.elapsed()
    }

    pub fn snapshot(&self) -> ProgressSnapshot {
        let elapsed_secs = self.start_time.elapsed().as_secs_f64();
        let session_bytes = self.bytes_transferred.saturating_sub(self.initial_bytes);
        let speed = if elapsed_secs > 0.001 {
            session_bytes as f64 / elapsed_secs
        } else {
            0.0
        };
        let remaining_bytes = self.total_bytes.saturating_sub(self.bytes_transferred);
        let eta_seconds = if speed > 1.0 {
            Some((remaining_bytes as f64 / speed).ceil() as u64)
        } else {
            None
        };
        let percent = if self.total_bytes == 0 {
            100.0
        } else {
            (self.bytes_transferred as f64 / self.total_bytes as f64) * 100.0
        };

        ProgressSnapshot {
            transfer_id: self.transfer_id.clone(),
            filename: self.filename.clone(),
            bytes_transferred: self.bytes_transferred,
            total_bytes: self.total_bytes,
            completed_chunks: self.completed_chunks,
            total_chunks: self.total_chunks,
            speed_bytes_per_sec: speed,
            eta_seconds,
            active_peers: self.active_peers,
            percent,
        }
    }

    pub fn to_event(&self) -> TransferEvent {
        let s = self.snapshot();
        TransferEvent::TransferProgress {
            transfer_id: s.transfer_id,
            filename: s.filename,
            bytes_transferred: s.bytes_transferred,
            total_bytes: s.total_bytes,
            speed_bytes_per_sec: s.speed_bytes_per_sec,
            eta_seconds: s.eta_seconds,
            completed_chunks: s.completed_chunks,
            total_chunks: s.total_chunks,
            active_peers: s.active_peers,
        }
    }
}

pub fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    let b = bytes as f64;
    if b >= GB {
        format!("{:.2} GB", b / GB)
    } else if b >= MB {
        format!("{:.2} MB", b / MB)
    } else if b >= KB {
        format!("{:.1} KB", b / KB)
    } else {
        format!("{bytes} B")
    }
}

pub fn format_speed(bytes_per_sec: f64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    if bytes_per_sec >= GB {
        format!("{:.1} GB/s", bytes_per_sec / GB)
    } else if bytes_per_sec >= MB {
        format!("{:.1} MB/s", bytes_per_sec / MB)
    } else if bytes_per_sec >= KB {
        format!("{:.1} KB/s", bytes_per_sec / KB)
    } else {
        format!("{:.0} B/s", bytes_per_sec)
    }
}

pub fn render_progress_bar(percent: f64, width: usize) -> String {
    let clamped = percent.clamp(0.0, 100.0);
    let filled = ((clamped / 100.0) * width as f64).round() as usize;
    let empty = width.saturating_sub(filled);
    format!("{}{}", "█".repeat(filled), "░".repeat(empty))
}

pub fn format_progress_summary(verb: &str, s: &ProgressSnapshot) -> String {
    let bar = render_progress_bar(s.percent, 20);
    let eta = s
        .eta_seconds
        .map(|sec| format!("{sec}s"))
        .unwrap_or_else(|| "--".to_owned());
    format!(
        "{verb} {}\n\n{bar}  {:>3.0}%\n\nTransferred: {} / {}\nSpeed:       {}\nETA:         {}\nChunks:      {} / {}\nPeers:       {}",
        s.filename,
        s.percent,
        format_bytes(s.bytes_transferred),
        format_bytes(s.total_bytes),
        format_speed(s.speed_bytes_per_sec),
        eta,
        s.completed_chunks,
        s.total_chunks,
        s.active_peers
    )
}

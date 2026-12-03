use std::path::PathBuf;

use clap::{Parser, Subcommand};

use crate::network::DEFAULT_DISCOVERY_PORT;
use crate::transfer::chunk::DEFAULT_CHUNK_SIZE;

#[derive(Debug, Parser)]
#[command(
    name = "dropship",
    version,
    about = "Encrypted, chunked, resumable P2P file transfer with LAN peer discovery"
)]
pub struct Cli {
    /// Override DropShip state directory (default: ~/.dropship).
    #[arg(long, global = true)]
    pub state_dir: Option<PathBuf>,

    /// Custom local peer display name for discovery and handshakes.
    #[arg(long, global = true)]
    pub name: Option<String>,

    /// UDP port used for LAN peer discovery beacons.
    #[arg(long, global = true, default_value_t = DEFAULT_DISCOVERY_PORT)]
    pub discovery_port: u16,

    /// Enable verbose structured logging output.
    #[arg(short, long, global = true)]
    pub verbose: bool,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Listen for incoming encrypted transfers and optionally share files for pull/multi-peer downloads.
    Listen {
        #[arg(short, long, default_value_t = 7878)]
        port: u16,

        #[arg(short, long, default_value = "./downloads")]
        output_dir: PathBuf,

        #[arg(short, long, default_value_t = 4)]
        workers: usize,

        #[arg(long)]
        overwrite: bool,

        #[arg(long)]
        no_discovery: bool,

        /// Share local files by their deterministic transfer ID for `dropship receive`.
        #[arg(long = "share")]
        share: Vec<PathBuf>,
    },

    /// Send a file to a peer (`host:port` or discovered peer name/ID).
    Send {
        path: PathBuf,
        peer: String,

        #[arg(short, long, default_value_t = 4)]
        workers: usize,

        #[arg(long, default_value_t = DEFAULT_CHUNK_SIZE)]
        chunk_size: usize,
    },

    /// Pull a transfer by ID from one or more peers simultaneously.
    Receive {
        transfer_id: String,

        #[arg(required = true)]
        peers: Vec<String>,

        #[arg(short, long, default_value = "./downloads")]
        output_dir: PathBuf,

        #[arg(short, long, default_value_t = 4)]
        workers: usize,

        #[arg(long)]
        overwrite: bool,
    },

    /// Discover DropShip peers announcing on the local network.
    Discover {
        #[arg(short, long, default_value_t = 3)]
        timeout: u64,
    },

    /// Show status of active, paused, and completed transfers.
    Status {
        transfer_id: Option<String>,
    },

    /// Run throughput, latency, memory, and concurrency benchmarks (1..16 workers).
    Benchmark {
        #[arg(long, default_value_t = 16)]
        size_mb: usize,

        #[arg(long, value_delimiter = ',', default_values_t = vec![1, 2, 4, 8, 16])]
        workers: Vec<usize>,
    },
}

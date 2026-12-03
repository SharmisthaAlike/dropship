# DropShip

Rust-based peer-to-peer file transfer system with end-to-end authenticated encryption, parallel chunking, resumable transfers, connection recovery, multi-peer downloads, and LAN peer discovery.

## Requirements

- Rust stable toolchain, including `cargo`
- Git

Install Rust on macOS or Linux with [rustup](https://rustup.rs/):

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source "$HOME/.cargo/env"
```

Verify the installation:

```bash
rustc --version
cargo --version
```

## Setup

Clone the repository and enter the project directory:

```bash
git clone https://github.com/SharmisthaAlike/dropship.git
cd dropship
```

Build the project and run its tests:

```bash
cargo build
cargo test --all-targets
```

## Usage

### 1. Listen & Discover Peers

Start a receiver in one terminal (announces on LAN via UDP discovery by default):

```bash
cargo run -- listen --port 7878 --output-dir ./downloads
```

Discover peers on the local network:

```bash
cargo run -- discover
```

### 2. Send a File

Send a file to an explicit `host:port` or a discovered peer name/ID:

```bash
cargo run -- send ./movie.mp4 127.0.0.1:7878 --workers 4
cargo run -- send ./movie.mp4 MacBook-Air
```

If a transfer is interrupted, re-running `send` automatically resumes from the verified chunks persisted in `~/.dropship/transfers/<transfer-id>/`.

### 3. Multi-Peer Pull (`receive`)

Peers can seed local files via `--share`:

```bash
cargo run -- listen --port 7871 --share ./movie.mp4
cargo run -- listen --port 7872 --share ./movie.mp4
```

Then pull chunks concurrently across multiple peers:

```bash
cargo run -- receive <transfer-id> 127.0.0.1:7871 127.0.0.1:7872 --output-dir ./downloads
```

### 4. Status & Benchmarks

Check active, paused, and completed transfers:

```bash
cargo run -- status
```

Run the transfer throughput, latency, memory, and worker-scaling benchmark:

```bash
cargo run --release -- benchmark --size-mb 16
# or:
cargo bench --bench transfer
```

## Implemented Scope

- **Protocol & Framing (`src/protocol/`)**: Length-prefixed JSON control frames + compact binary `ChunkData` framing, protocol version negotiation, strict metadata & filename sanitization (path traversal and overwrite protection).
- **Cryptography (`src/crypto/`)**: Persistent peer identity, ephemeral X25519 key exchange per session, HKDF-SHA256 directional key derivation, and ChaCha20-Poly1305 AEAD encryption with monotonic sequence nonces.
- **Chunking, Resume & Parallelism (`src/transfer/`)**: Streaming SHA-256 chunking (`1 MiB` default), atomic chunk & manifest persistence in `~/.dropship/transfers/<transfer-id>/`, corruption detection on resume, concurrent worker pools, multi-peer chunk scheduling, and real-time progress UX.
- **Networking & Discovery (`src/network/`)**: Connection/IO timeouts, exponential backoff retry & recovery, and UDP LAN peer discovery with TTL expiration and deduplication.
- **Desktop Frontend (Future)**: Tracked in `PLAN.md` Section 19; the core `TransferManager` API in `src/transfer/mod.rs` is decoupled from the CLI for future Tauri integration.

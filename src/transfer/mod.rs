pub mod chunk;
pub mod manifest;
pub mod progress;
pub mod receiver;
pub mod sender;

use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::{broadcast, watch};

use crate::crypto::PeerIdentity;
use crate::error::Result;
use crate::network::{
    discover_peers, resolve_peer_address, DiscoveredPeer, RetryPolicy, DEFAULT_DISCOVERY_PORT,
};
use chunk::DEFAULT_CHUNK_SIZE;
use manifest::{default_state_dir, list_manifests, load_manifest, TransferManifest};
use progress::{EventSender, TransferEvent};
use receiver::{receive_from_peers, run_listener, ListenConfig, PullConfig, ReceiveSummary};
use sender::{send_file, SendConfig, SendSummary};

/// High-level application configuration shared across CLI and any future GUI/Tauri layer.
#[derive(Debug, Clone)]
pub struct TransferConfig {
    pub state_dir: PathBuf,
    pub output_dir: PathBuf,
    pub chunk_size: usize,
    pub workers: usize,
    pub discovery_port: u16,
    pub enable_discovery: bool,
    pub overwrite: bool,
    pub retry_policy: RetryPolicy,
}

impl Default for TransferConfig {
    fn default() -> Self {
        Self {
            state_dir: default_state_dir(),
            output_dir: PathBuf::from("./downloads"),
            chunk_size: DEFAULT_CHUNK_SIZE,
            workers: 4,
            discovery_port: DEFAULT_DISCOVERY_PORT,
            enable_discovery: true,
            overwrite: false,
            retry_policy: RetryPolicy::default(),
        }
    }
}

/// Core DropShip coordinator exposing high-level transfer operations independently of the CLI.
pub struct TransferManager {
    config: TransferConfig,
    identity: PeerIdentity,
    events: EventSender,
}

impl TransferManager {
    pub async fn new(config: TransferConfig, peer_name: Option<&str>) -> Result<Self> {
        let identity_path = config.state_dir.join("identity.json");
        let identity = PeerIdentity::load_or_create(&identity_path, peer_name).await?;
        let (events, _) = broadcast::channel(256);
        Ok(Self {
            config,
            identity,
            events,
        })
    }

    pub fn identity(&self) -> &PeerIdentity {
        &self.identity
    }

    pub fn config(&self) -> &TransferConfig {
        &self.config
    }

    pub fn subscribe(&self) -> broadcast::Receiver<TransferEvent> {
        self.events.subscribe()
    }

    pub async fn discover_peers(&self, timeout: Duration) -> Result<Vec<DiscoveredPeer>> {
        discover_peers(
            self.config.discovery_port,
            timeout,
            Some(&self.identity.peer_id),
        )
        .await
    }

    pub async fn send(&self, path: &Path, peer: &str) -> Result<SendSummary> {
        let address = resolve_peer_address(
            peer,
            self.config.discovery_port,
            Duration::from_secs(2),
            Some(&self.identity.peer_id),
        )
        .await?;

        let send_cfg = SendConfig {
            chunk_size: self.config.chunk_size,
            workers: self.config.workers,
            retry_policy: self.config.retry_policy.clone(),
            state_dir: self.config.state_dir.clone(),
        };

        send_file(
            path,
            &address,
            &self.identity,
            &send_cfg,
            Some(&self.events),
        )
        .await
    }

    pub async fn receive(&self, transfer_id: &str, peers: &[String]) -> Result<ReceiveSummary> {
        let mut resolved = Vec::with_capacity(peers.len());
        for p in peers {
            let addr = resolve_peer_address(
                p,
                self.config.discovery_port,
                Duration::from_secs(2),
                Some(&self.identity.peer_id),
            )
            .await?;
            resolved.push(addr);
        }

        let pull_cfg = PullConfig {
            output_dir: self.config.output_dir.clone(),
            state_dir: self.config.state_dir.clone(),
            workers_per_peer: self.config.workers,
            overwrite: self.config.overwrite,
            retry_policy: self.config.retry_policy.clone(),
        };

        receive_from_peers(
            transfer_id,
            &resolved,
            &self.identity,
            &pull_cfg,
            Some(&self.events),
        )
        .await
    }

    pub async fn listen(
        &self,
        port: u16,
        shared_files: Vec<PathBuf>,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let listener = TcpListener::bind(("0.0.0.0", port)).await?;
        self.listen_on(listener, shared_files, shutdown).await
    }

    pub async fn listen_on(
        &self,
        listener: TcpListener,
        shared_files: Vec<PathBuf>,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let listen_cfg = ListenConfig {
            port: listener.local_addr()?.port(),
            discovery_port: self.config.discovery_port,
            enable_discovery: self.config.enable_discovery,
            output_dir: self.config.output_dir.clone(),
            state_dir: self.config.state_dir.clone(),
            workers: self.config.workers,
            overwrite: self.config.overwrite,
            io_timeout: self.config.retry_policy.io_timeout,
            shared_files,
            chunk_size: self.config.chunk_size,
        };

        run_listener(
            listener,
            self.identity.clone(),
            listen_cfg,
            Some(self.events.clone()),
            shutdown,
        )
        .await
    }

    pub async fn status(&self, transfer_id: &str) -> Result<Option<TransferManifest>> {
        load_manifest(&self.config.state_dir, transfer_id).await
    }

    pub async fn list_transfers(&self) -> Result<Vec<TransferManifest>> {
        list_manifests(&self.config.state_dir).await
    }
}

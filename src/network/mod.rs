pub mod connection;
pub mod discovery;

pub use connection::{EncryptedReader, EncryptedWriter, PeerConnection, RetryPolicy};
pub use discovery::{
    discover_peers, resolve_peer_address, run_announcer, DiscoveredPeer, DiscoveryBeacon,
    PeerRegistry, DEFAULT_DISCOVERY_PORT, DEFAULT_PEER_TTL,
};

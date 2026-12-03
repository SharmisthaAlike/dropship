use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tokio::net::UdpSocket;
use tokio::sync::watch;
use tracing::{debug, warn};

use crate::crypto::PeerIdentity;
use crate::error::{DropshipError, Result};
use crate::protocol::ProtocolVersion;

pub const DEFAULT_DISCOVERY_PORT: u16 = 7879;
pub const DEFAULT_PEER_TTL: Duration = Duration::from_secs(12);
const BEACON_MAGIC: &str = "DROPSHIP_DISCOVERY_V1";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DiscoveryBeacon {
    pub magic: String,
    pub peer_id: String,
    pub peer_name: String,
    pub tcp_port: u16,
    pub protocol_version: ProtocolVersion,
    pub timestamp_unix: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredPeer {
    pub peer_id: String,
    pub peer_name: String,
    pub address: SocketAddr,
    pub last_seen: Instant,
}

/// Tracks discovered LAN peers with deduplication and TTL expiration.
#[derive(Debug, Default)]
pub struct PeerRegistry {
    peers: HashMap<String, DiscoveredPeer>,
}

impl PeerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn upsert_beacon(
        &mut self,
        beacon: &DiscoveryBeacon,
        source_ip: IpAddr,
        now: Instant,
    ) -> bool {
        if beacon.magic != BEACON_MAGIC || beacon.peer_id.is_empty() || beacon.tcp_port == 0 {
            return false;
        }
        if !ProtocolVersion::CURRENT.is_compatible_with(beacon.protocol_version) {
            return false;
        }
        let addr = SocketAddr::new(source_ip, beacon.tcp_port);
        let is_new = !self.peers.contains_key(&beacon.peer_id);
        self.peers.insert(
            beacon.peer_id.clone(),
            DiscoveredPeer {
                peer_id: beacon.peer_id.clone(),
                peer_name: beacon.peer_name.clone(),
                address: addr,
                last_seen: now,
            },
        );
        is_new
    }

    pub fn prune_expired(&mut self, ttl: Duration, now: Instant) -> Vec<String> {
        let mut expired = Vec::new();
        self.peers.retain(|id, peer| {
            let keep = now.duration_since(peer.last_seen) <= ttl;
            if !keep {
                expired.push(id.clone());
            }
            keep
        });
        expired
    }

    pub fn list(&self) -> Vec<DiscoveredPeer> {
        let mut out: Vec<_> = self.peers.values().cloned().collect();
        out.sort_by(|a, b| {
            a.peer_name
                .cmp(&b.peer_name)
                .then(a.peer_id.cmp(&b.peer_id))
        });
        out
    }

    /// Resolves a peer by exact `peer_id`, `peer_id` prefix, or case-insensitive `peer_name`.
    pub fn resolve(&self, query: &str) -> Option<&DiscoveredPeer> {
        if let Some(exact) = self.peers.get(query) {
            return Some(exact);
        }
        let q_lower = query.to_ascii_lowercase();
        self.peers.values().find(|peer| {
            peer.peer_name.to_ascii_lowercase() == q_lower || peer.peer_id.starts_with(query)
        })
    }
}

/// Periodically broadcasts UDP LAN presence announcements while a listener is running.
pub async fn run_announcer(
    identity: PeerIdentity,
    tcp_port: u16,
    discovery_port: u16,
    interval: Duration,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let socket = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)).await?;
    socket.set_broadcast(true)?;

    let broadcast_target = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::BROADCAST, discovery_port));
    let loopback_target = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, discovery_port));

    loop {
        let beacon = DiscoveryBeacon {
            magic: BEACON_MAGIC.to_owned(),
            peer_id: identity.peer_id.clone(),
            peer_name: identity.peer_name.clone(),
            tcp_port,
            protocol_version: ProtocolVersion::CURRENT,
            timestamp_unix: unix_now(),
        };

        if let Ok(payload) = serde_json::to_vec(&beacon) {
            if let Err(err) = socket.send_to(&payload, broadcast_target).await {
                debug!(%err, "UDP broadcast announce skipped");
            }
            if let Err(err) = socket.send_to(&payload, loopback_target).await {
                debug!(%err, "UDP loopback announce skipped");
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }
    Ok(())
}

/// Listens on `discovery_port` for LAN announcements up to `timeout` and returns deduplicated peers.
pub async fn discover_peers(
    discovery_port: u16,
    timeout: Duration,
    self_peer_id: Option<&str>,
) -> Result<Vec<DiscoveredPeer>> {
    let std_sock = bind_discovery_socket(discovery_port)?;
    std_sock.set_nonblocking(true)?;
    let socket = UdpSocket::from_std(std_sock)?;

    let mut registry = PeerRegistry::new();
    let deadline = tokio::time::Instant::now() + timeout;
    let mut buf = vec![0u8; 4096];

    loop {
        let now_tokio = tokio::time::Instant::now();
        if now_tokio >= deadline {
            break;
        }
        let remaining = deadline - now_tokio;

        match tokio::time::timeout(remaining, socket.recv_from(&mut buf)).await {
            Ok(Ok((len, src_addr))) => {
                match serde_json::from_slice::<DiscoveryBeacon>(&buf[..len]) {
                    Ok(beacon) => {
                        if let Some(my_id) = self_peer_id {
                            if beacon.peer_id == my_id {
                                continue;
                            }
                        }
                        registry.upsert_beacon(&beacon, src_addr.ip(), Instant::now());
                    }
                    Err(err) => {
                        warn!(%src_addr, %err, "ignoring malformed discovery beacon");
                    }
                }
            }
            Ok(Err(err)) => return Err(DropshipError::Io(err)),
            Err(_) => break,
        }
    }

    registry.prune_expired(DEFAULT_PEER_TTL, Instant::now());
    Ok(registry.list())
}

/// Resolves either an explicit `host:port` socket address OR a peer name/ID via LAN discovery.
pub async fn resolve_peer_address(
    peer: &str,
    discovery_port: u16,
    discover_timeout: Duration,
    self_peer_id: Option<&str>,
) -> Result<String> {
    if peer.parse::<SocketAddr>().is_ok() {
        return Ok(peer.to_owned());
    }
    // Also allow host:port such as localhost:7878
    if peer.contains(':') && tokio::net::lookup_host(peer).await.is_ok() {
        return Ok(peer.to_owned());
    }

    let peers = discover_peers(discovery_port, discover_timeout, self_peer_id).await?;
    let mut registry = PeerRegistry::new();
    for p in peers {
        registry.peers.insert(p.peer_id.clone(), p);
    }

    registry
        .resolve(peer)
        .map(|p| p.address.to_string())
        .ok_or_else(|| {
            DropshipError::PeerNotFound(format!(
                "could not resolve peer '{peer}' as socket address or via LAN discovery"
            ))
        })
}

fn bind_discovery_socket(port: u16) -> Result<std::net::UdpSocket> {
    let sock = std::net::UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port))?;
    sock.set_broadcast(true)?;
    Ok(sock)
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deduplicates_and_expires_peers() {
        let mut reg = PeerRegistry::new();
        let t0 = Instant::now();
        let b1 = DiscoveryBeacon {
            magic: BEACON_MAGIC.to_owned(),
            peer_id: "7e42abcd".to_owned(),
            peer_name: "MacBook-Air".to_owned(),
            tcp_port: 7878,
            protocol_version: ProtocolVersion::CURRENT,
            timestamp_unix: 100,
        };

        assert!(reg.upsert_beacon(&b1, IpAddr::V4(Ipv4Addr::new(192, 168, 1, 42)), t0));
        // Duplicate peer updates in place
        assert!(!reg.upsert_beacon(
            &b1,
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 43)),
            t0 + Duration::from_secs(2)
        ));
        assert_eq!(reg.list().len(), 1);
        assert_eq!(
            reg.resolve("macbook-air").unwrap().address.to_string(),
            "192.168.1.43:7878"
        );
        assert_eq!(reg.resolve("7e42").unwrap().peer_id, "7e42abcd");

        let expired = reg.prune_expired(Duration::from_secs(5), t0 + Duration::from_secs(10));
        assert_eq!(expired, vec!["7e42abcd"]);
        assert!(reg.list().is_empty());
    }
}

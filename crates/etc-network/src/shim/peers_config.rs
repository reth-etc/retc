//! UPSTREAM SHIM (`docs/UPSTREAM_SHIMS.md`, item 8, "Peer scoring presets"): Reth's default peer
//! scoring bans the only peers of a small network, and has no preset for one.
//!
//! Remove when: Reth offers a `PeersConfig` preset or a `NetworkArgs` option for networks with a
//! handful of peers.

use reth_network::PeersConfig;
use reth_network_api::Reputation;
use std::time::Duration;

/// How long a peer stays banned after its reputation drops below the ban threshold. Reth bans
/// for 12 hours, which on a network with a handful of peers outlasts the node's run.
const BAN_DURATION: Duration = Duration::from_mins(15);

/// Reputation change for a request that timed out. Reth's `-4096` bans a peer after 13 timeouts,
/// and a header download that sends every request to its only peer reaches that in minutes.
const TIMEOUT_REPUTATION: Reputation = 0;

/// Reputation change for a peer that closed the session. Reth's `-4096` bans a peer after 13
/// disconnects, but ETC peers restart and drop sessions routinely.
const DROPPED_REPUTATION: Reputation = -1024;

/// Adapts Reth's peer scoring to a network where a node may have a handful of peers: timeouts cost
/// nothing, a closed session costs less, a ban is short. Only values still at Reth's default are
/// replaced, so a `[peers]` section in `reth.toml` wins; the other penalties are unchanged.
pub fn pow_peers_config(peers: &mut PeersConfig) {
    let reth = PeersConfig::default();
    let weights = &mut peers.reputation_weights;
    if weights.timeout == reth.reputation_weights.timeout {
        weights.timeout = TIMEOUT_REPUTATION;
    }
    if weights.dropped == reth.reputation_weights.dropped {
        weights.dropped = DROPPED_REPUTATION;
    }
    if peers.ban_duration == reth.ban_duration {
        peers.ban_duration = BAN_DURATION;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reth_network::types::{Peer, PeerAddr, PeerConnectionState, ReputationChangeOutcome};
    use reth_network_api::ReputationChangeKind;
    use std::net::SocketAddr;

    /// The number of `kind` changes after which a connected peer with the weights of `peers` is
    /// banned, or `None` when `limit` changes do not ban it.
    fn changes_until_banned(
        peers: &PeersConfig,
        kind: ReputationChangeKind,
        limit: usize,
    ) -> Option<usize> {
        let addr = PeerAddr::from_tcp(SocketAddr::from(([10, 0, 0, 1], 30303)));
        let mut peer = Peer::with_state(addr, PeerConnectionState::Out);
        let change = peers.reputation_weights.change(kind).as_i32();
        (1..=limit).find(|_| {
            matches!(peer.apply_reputation(change, kind), ReputationChangeOutcome::DisconnectAndBan)
        })
    }

    #[test]
    fn request_timeouts_do_not_ban_the_only_peer() {
        // Reth's defaults ban a peer on its 13th timeout, which is how a lone mordor peer was
        // lost after 17 minutes of header requests.
        let mut peers = PeersConfig::default();
        assert_eq!(changes_until_banned(&peers, ReputationChangeKind::Timeout, 1_000), Some(13));
        assert_eq!(changes_until_banned(&peers, ReputationChangeKind::Dropped, 1_000), Some(13));
        assert_eq!(peers.ban_duration, Duration::from_hours(12));

        pow_peers_config(&mut peers);
        assert_eq!(changes_until_banned(&peers, ReputationChangeKind::Timeout, 1_000_000), None);
        assert_eq!(changes_until_banned(&peers, ReputationChangeKind::Dropped, 1_000), Some(51));
        assert_eq!(peers.ban_duration, BAN_DURATION);
    }

    #[test]
    fn misbehaviour_still_bans_a_peer() {
        let mut peers = PeersConfig::default();
        let reth = peers.reputation_weights.clone();
        pow_peers_config(&mut peers);
        let weights = &peers.reputation_weights;
        assert_eq!(weights.bad_message, reth.bad_message);
        assert_eq!(weights.bad_block, reth.bad_block);
        assert_eq!(weights.bad_protocol, reth.bad_protocol);
        assert_eq!(weights.failed_to_connect, reth.failed_to_connect);
        assert_eq!(changes_until_banned(&peers, ReputationChangeKind::BadBlock, 100), Some(4));
        assert_eq!(changes_until_banned(&peers, ReputationChangeKind::BadProtocol, 100), Some(1));
    }

    #[test]
    fn configured_peer_scoring_is_kept() {
        let mut peers = PeersConfig::default();
        peers.reputation_weights.timeout = -2048;
        peers.reputation_weights.dropped = -512;
        peers.ban_duration = Duration::from_hours(1);
        let configured = peers.clone();
        pow_peers_config(&mut peers);
        assert_eq!(peers, configured);
    }
}

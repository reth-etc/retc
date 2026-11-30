//! Where a block on the live import path came from.

use reth_network_api::PeerId;
use std::fmt;

/// The source of a block the live path imports: a peer, or the node itself (a sealed block it
/// built). Only a peer can be penalised, relayed back to or have its block postponed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Origin {
    /// A block a peer announced or served.
    Peer(PeerId),
    /// A block the node sealed itself.
    Local,
}

impl Origin {
    /// The peer, when the block came from one.
    pub const fn peer(&self) -> Option<PeerId> {
        match self {
            Self::Peer(peer) => Some(*peer),
            Self::Local => None,
        }
    }
}

impl fmt::Display for Origin {
    // A peer prints as its id alone, so the logs read as they did when they named the peer.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Peer(peer) => fmt::Display::fmt(peer, f),
            Self::Local => f.write_str("local"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_peer_displays_as_its_id() {
        let peer = PeerId::random();
        assert_eq!(Origin::Peer(peer).to_string(), peer.to_string());
        assert_eq!(Origin::Local.to_string(), "local");
    }
}

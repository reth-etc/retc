//! UPSTREAM SHIM (`docs/UPSTREAM_SHIMS.md`, item 4): Reth's launcher advertises total difficulty
//! zero in the `eth` `Status` handshake and `FullNetwork` has no hook to change it. A head whose
//! total difficulty is not known yet is not advertised at all.
//!
//! Remove when: Reth sources the `Head::total_difficulty` of its `update_status` calls from a hook
//! (item 4). The announcement channel and the outcome queue the driver needs are
//! [`crate::network::PowNetwork`], not here.

use crate::excuse_empty::ExcuseEmpty;
use alloy_eips::eip2124::{ForkFilter, Head};
use enr::{secp256k1::SecretKey, Enr};
use etc_engine::td::TdStore;
use reth_network::{
    types::{BlockRangeUpdate, DisconnectReason},
    NetworkSyncUpdater, SyncState,
};
use reth_network_api::{
    events::{NetworkPeersEvents, PeerEventStream},
    test_utils::{PeersHandle, PeersHandleProvider},
    BlockDownloaderProvider, CellCustody, DiscoveryEvent, NetworkError, NetworkEvent,
    NetworkEventListenerProvider, NetworkInfo, NetworkStatus, PeerId, PeerInfo, PeerKind,
    PeerRequest, Peers, PeersInfo, Reputation, ReputationChangeKind,
};
use reth_network_peers::{NodeRecord, TrustedPeer};
use reth_provider::{BlockHashReader, BlockNumReader, DatabaseProviderFactory, HeaderProvider};
use reth_tokio_util::EventStream;
use std::{fmt, future::Future, net::SocketAddr};
use tokio::sync::oneshot;
use tokio_stream::wrappers::UnboundedReceiverStream;

/// Reth's network component with the real total difficulty in the `eth` `Status` handshake: it
/// rewrites `Head::total_difficulty` of every `update_status` from the [`TdStore`], drops an
/// update whose head has no known total difficulty, and delegates everything else. Reth sends
/// zero, and `PoW` peers never ask a node that advertises it for blocks.
#[derive(Clone)]
pub struct EtcNetwork<Net, P> {
    inner: Net,
    td: TdStore<P>,
}

impl<Net, P> EtcNetwork<Net, P> {
    /// Wraps `inner`, taking the total difficulty of every status update from `td`.
    pub const fn new(inner: Net, td: TdStore<P>) -> Self {
        Self { inner, td }
    }

    /// Returns the wrapped network, Reth's `NetworkHandle`.
    pub const fn handle(&self) -> &Net {
        &self.inner
    }
}

impl<Net: fmt::Debug, P> fmt::Debug for EtcNetwork<Net, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EtcNetwork")
            .field("inner", &self.inner)
            .field("td", &self.td)
            .finish_non_exhaustive()
    }
}

impl<Net, P> NetworkSyncUpdater for EtcNetwork<Net, P>
where
    Net: NetworkSyncUpdater,
    P: DatabaseProviderFactory
        + HeaderProvider
        + BlockHashReader
        + BlockNumReader
        + Send
        + Sync
        + 'static,
{
    fn update_sync_state(&self, state: SyncState) {
        self.inner.update_sync_state(state)
    }

    /// Forwards `head` with its total difficulty. When it is not known (neither stored nor
    /// computable from the parent's, or the read failed) the update is dropped: advertising the
    /// new hash with zero would make a peer that connects in between take it for a head with no
    /// work. The indexer reports the head once it stores the value. Synchronous, so it does a
    /// fixed number of point reads on the calling thread.
    fn update_status(&self, head: Head) {
        if let Some(head) = self.td.head_with_td(head) {
            self.inner.update_status(head);
        }
    }

    fn update_block_range(&self, update: BlockRangeUpdate) {
        self.inner.update_block_range(update)
    }

    fn set_fork_filter(&self, fork_filter: ForkFilter) {
        self.inner.set_fork_filter(fork_filter)
    }
}

impl<Net: NetworkInfo, P: Send + Sync> NetworkInfo for EtcNetwork<Net, P> {
    fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr()
    }

    fn network_status(&self) -> impl Future<Output = Result<NetworkStatus, NetworkError>> + Send {
        self.inner.network_status()
    }

    fn chain_id(&self) -> u64 {
        self.inner.chain_id()
    }

    fn cell_custody(&self) -> &CellCustody {
        self.inner.cell_custody()
    }

    fn is_syncing(&self) -> bool {
        self.inner.is_syncing()
    }

    fn is_initially_syncing(&self) -> bool {
        self.inner.is_initially_syncing()
    }
}

impl<Net: NetworkPeersEvents, P: Send + Sync> NetworkPeersEvents for EtcNetwork<Net, P> {
    fn peer_events(&self) -> PeerEventStream {
        self.inner.peer_events()
    }
}

impl<Net: NetworkEventListenerProvider, P: Send + Sync> NetworkEventListenerProvider
    for EtcNetwork<Net, P>
{
    type Primitives = Net::Primitives;

    fn event_listener(&self) -> EventStream<NetworkEvent<PeerRequest<Self::Primitives>>> {
        self.inner.event_listener()
    }

    fn discovery_listener(&self) -> UnboundedReceiverStream<DiscoveryEvent> {
        self.inner.discovery_listener()
    }
}

impl<Net: PeersInfo, P: Send + Sync> PeersInfo for EtcNetwork<Net, P> {
    fn num_connected_peers(&self) -> usize {
        self.inner.num_connected_peers()
    }

    fn local_node_record(&self) -> NodeRecord {
        self.inner.local_node_record()
    }

    fn local_enr(&self) -> Enr<SecretKey> {
        self.inner.local_enr()
    }
}

impl<Net: Peers, P: Send + Sync> Peers for EtcNetwork<Net, P> {
    fn add_peer(&self, peer: PeerId, tcp_addr: SocketAddr) {
        self.inner.add_peer(peer, tcp_addr)
    }

    fn add_peer_with_udp(&self, peer: PeerId, tcp_addr: SocketAddr, udp_addr: SocketAddr) {
        self.inner.add_peer_with_udp(peer, tcp_addr, udp_addr)
    }

    fn add_trusted_peer_id(&self, peer: PeerId) {
        self.inner.add_trusted_peer_id(peer)
    }

    fn add_trusted_peer(&self, peer: PeerId, tcp_addr: SocketAddr) {
        self.inner.add_trusted_peer(peer, tcp_addr)
    }

    fn add_trusted_peer_with_udp(&self, peer: PeerId, tcp_addr: SocketAddr, udp_addr: SocketAddr) {
        self.inner.add_trusted_peer_with_udp(peer, tcp_addr, udp_addr)
    }

    fn add_trusted_peer_node(&self, peer: TrustedPeer) {
        self.inner.add_trusted_peer_node(peer)
    }

    fn add_peer_kind(
        &self,
        peer: PeerId,
        kind: Option<PeerKind>,
        tcp_addr: SocketAddr,
        udp_addr: Option<SocketAddr>,
    ) {
        self.inner.add_peer_kind(peer, kind, tcp_addr, udp_addr)
    }

    fn get_trusted_peers(
        &self,
    ) -> impl Future<Output = Result<Vec<PeerInfo>, NetworkError>> + Send {
        self.inner.get_trusted_peers()
    }

    fn get_basic_peers(&self) -> impl Future<Output = Result<Vec<PeerInfo>, NetworkError>> + Send {
        self.inner.get_basic_peers()
    }

    fn get_peers_by_kind(
        &self,
        kind: PeerKind,
    ) -> impl Future<Output = Result<Vec<PeerInfo>, NetworkError>> + Send {
        self.inner.get_peers_by_kind(kind)
    }

    fn get_all_peers(&self) -> impl Future<Output = Result<Vec<PeerInfo>, NetworkError>> + Send {
        self.inner.get_all_peers()
    }

    fn get_peer_by_id(
        &self,
        peer_id: PeerId,
    ) -> impl Future<Output = Result<Option<PeerInfo>, NetworkError>> + Send {
        self.inner.get_peer_by_id(peer_id)
    }

    fn get_peers_by_id(
        &self,
        peer_ids: Vec<PeerId>,
    ) -> impl Future<Output = Result<Vec<PeerInfo>, NetworkError>> + Send {
        self.inner.get_peers_by_id(peer_ids)
    }

    fn remove_peer(&self, peer: PeerId, kind: PeerKind) {
        self.inner.remove_peer(peer, kind)
    }

    fn disconnect_peer(&self, peer: PeerId) {
        self.inner.disconnect_peer(peer)
    }

    fn disconnect_peer_with_reason(&self, peer: PeerId, reason: DisconnectReason) {
        self.inner.disconnect_peer_with_reason(peer, reason)
    }

    fn ban_peer(&self, peer: PeerId) {
        self.inner.ban_peer(peer)
    }

    fn unban_peer(&self, peer: PeerId) {
        self.inner.unban_peer(peer)
    }

    fn connect_peer(&self, peer: PeerId, tcp_addr: SocketAddr) {
        self.inner.connect_peer(peer, tcp_addr)
    }

    fn connect_peer_kind(
        &self,
        peer: PeerId,
        kind: PeerKind,
        tcp_addr: SocketAddr,
        udp_addr: Option<SocketAddr>,
    ) {
        self.inner.connect_peer_kind(peer, kind, tcp_addr, udp_addr)
    }

    fn reputation_change(&self, peer_id: PeerId, kind: ReputationChangeKind) {
        self.inner.reputation_change(peer_id, kind)
    }

    fn reputation_by_id(
        &self,
        peer_id: PeerId,
    ) -> impl Future<Output = Result<Option<Reputation>, NetworkError>> + Send {
        self.inner.reputation_by_id(peer_id)
    }
}

impl<Net: PeersHandleProvider, P> PeersHandleProvider for EtcNetwork<Net, P> {
    fn peers_handle(&self) -> &PeersHandle {
        self.inner.peers_handle()
    }
}

impl<Net: BlockDownloaderProvider, P> BlockDownloaderProvider for EtcNetwork<Net, P> {
    type Client = ExcuseEmpty<Net::Client>;

    /// The client of the engine's and the driver's downloads: it excuses a peer for an empty bodies
    /// answer ([`ExcuseEmpty`]).
    fn fetch_client(
        &self,
    ) -> impl Future<Output = Result<Self::Client, oneshot::error::RecvError>> + Send {
        let client = self.inner.fetch_client();
        async { client.await.map(ExcuseEmpty::new) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::U256;
    use etc_engine::test_utils::{chain, head, insert_canonical, test_store};
    use reth_network::types::BlockRangeUpdate;
    use std::sync::{Arc, Mutex};

    /// A network that records the heads [`NetworkSyncUpdater::update_status`] receives.
    #[derive(Debug, Clone, Default)]
    struct RecordingNetwork(Arc<Mutex<Vec<Head>>>);

    impl RecordingNetwork {
        /// The heads received so far, in order.
        fn heads(&self) -> Vec<Head> {
            self.0.lock().unwrap().clone()
        }
    }

    impl NetworkSyncUpdater for RecordingNetwork {
        fn update_sync_state(&self, _state: SyncState) {}

        fn update_status(&self, head: Head) {
            self.0.lock().unwrap().push(head);
        }

        fn update_block_range(&self, _update: BlockRangeUpdate) {}
    }

    #[test]
    fn update_status_forwards_the_head_with_its_total_difficulty() {
        let (factory, store) = test_store();
        let headers = chain(None, &[100; 3], 0);
        insert_canonical(&factory, &headers);
        assert_eq!(store.index_canonical(2).unwrap().map(|i| i.blocks), Some(0..=1));
        let inner = RecordingNetwork::default();
        let network = EtcNetwork::new(inner.clone(), store);

        // Stored, then computed from the stored parent.
        let heads = [(&headers[1], 200), (&headers[2], 300)];
        for (header, _) in heads {
            network.update_status(head(header));
        }
        let expected: Vec<_> = heads
            .into_iter()
            .map(|(header, td)| Head { total_difficulty: U256::from(td), ..head(header) })
            .collect();
        assert_eq!(inner.heads(), expected);
    }

    #[test]
    fn update_status_drops_a_head_whose_total_difficulty_is_unknown() {
        let (factory, store) = test_store();
        let headers = chain(None, &[100; 4], 0);
        insert_canonical(&factory, &headers);
        // Only block 0 is indexed: block 1 is computable, block 3's parent is not stored, and
        // the head of a block the database does not hold is unknown.
        assert_eq!(store.index_canonical(1).unwrap().map(|i| i.blocks), Some(0..=0));
        let unknown = chain(Some(&headers[3]), &[100], 1).remove(0);
        let inner = RecordingNetwork::default();
        let network = EtcNetwork::new(inner.clone(), store);

        network.update_status(head(&headers[3]));
        network.update_status(head(&unknown));
        assert_eq!(inner.heads(), []);

        // A computable head is forwarded after the dropped ones.
        network.update_status(head(&headers[1]));
        let expected = Head { total_difficulty: U256::from(200), ..head(&headers[1]) };
        assert_eq!(inner.heads(), [expected]);
    }
}

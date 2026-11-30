//! UPSTREAM SHIM (`docs/UPSTREAM_SHIMS.md`, item 15): Reth's `EthRequestHandler` answers
//! `GetBlockHeaders` and `GetBlockBodies` from the provider alone, and the blocks of the engine
//! tree that are not canonical (a lighter sibling, a reorged-out head) are not there. The
//! reference client serves them by hash.
//!
//! Remove when: the request handler takes a block source for what the provider lacks (item 15).
//! Then delete [`SideBlockServer`] and `start_network`, and let `build_network` call Reth's
//! `start_network` again.

use alloy_consensus::Header;
use alloy_eips::BlockHashOrNumber;
use alloy_primitives::B256;
use alloy_rlp::Encodable;
use reth_eth_wire::{BlockBodies, BlockHeaders, HeadersDirection, NetworkPrimitives};
use reth_ethereum_primitives::{Block, BlockBody};
use reth_network::eth_requests::IncomingEthRequest;
use reth_primitives_traits::RecoveredBlock;
use reth_provider::{BlockReader, HeaderProvider};
use std::sync::{Arc, OnceLock};
use tokio::sync::mpsc;

/// Most headers and bodies one answer holds, and the soft size limit of an answer, as Reth's.
const MAX_SERVE: usize = 1024;
const SOFT_RESPONSE_LIMIT: usize = 2 * 1024 * 1024;

type Lookup = Box<dyn Fn(B256) -> Option<Arc<RecoveredBlock<Block>>> + Send + Sync>;

/// Looks a non-canonical block of the engine up by hash. The driver installs the lookup once it
/// runs; until then nothing is found.
#[derive(Clone, Default)]
pub struct SideLookup(Arc<OnceLock<Lookup>>);

impl SideLookup {
    /// Installs `lookup`, once.
    pub fn set(
        &self,
        lookup: impl Fn(B256) -> Option<Arc<RecoveredBlock<Block>>> + Send + Sync + 'static,
    ) {
        let _ = self.0.set(Box::new(lookup));
    }

    fn get(&self, hash: B256) -> Option<Arc<RecoveredBlock<Block>>> {
        self.0.get()?(hash)
    }
}

impl std::fmt::Debug for SideLookup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SideLookup")
    }
}

/// Sits in front of Reth's `EthRequestHandler`: answers the by-hash header and body requests the
/// provider cannot, and passes every other request on.
#[derive(Debug)]
pub struct SideBlockServer<P, N: NetworkPrimitives> {
    provider: P,
    side: SideLookup,
    incoming: mpsc::Receiver<IncomingEthRequest<N>>,
    inner: mpsc::Sender<IncomingEthRequest<N>>,
}

impl<P, N> SideBlockServer<P, N>
where
    P: HeaderProvider<Header = Header> + BlockReader<Block = Block>,
    N: NetworkPrimitives<BlockHeader = Header, BlockBody = BlockBody>,
{
    /// Serves from `side` what `provider` lacks, taking requests from `incoming` and passing the
    /// others to `inner`.
    pub const fn new(
        provider: P,
        side: SideLookup,
        incoming: mpsc::Receiver<IncomingEthRequest<N>>,
        inner: mpsc::Sender<IncomingEthRequest<N>>,
    ) -> Self {
        Self { provider, side, incoming, inner }
    }

    /// The run loop: ends when the network manager drops its sender.
    pub async fn run(mut self) {
        while let Some(request) = self.incoming.recv().await {
            if let Some(request) = self.serve(request)
                && self.inner.send(request).await.is_err()
            {
                return;
            }
        }
    }

    /// The side block `hash`, when the provider does not hold it.
    fn side_block(&self, hash: B256) -> Option<Arc<RecoveredBlock<Block>>> {
        let block = self.side.get(hash)?;
        self.provider.header(hash).ok().flatten().is_none().then_some(block)
    }

    /// Answers `request` if it needs a side block, else hands it back.
    pub(crate) fn serve(&self, request: IncomingEthRequest<N>) -> Option<IncomingEthRequest<N>> {
        match request {
            IncomingEthRequest::GetBlockHeaders { peer_id, request, response } => {
                let BlockHashOrNumber::Hash(start) = request.start_block else {
                    return Some(IncomingEthRequest::GetBlockHeaders { peer_id, request, response });
                };
                let Some(first) = self.side_block(start) else {
                    return Some(IncomingEthRequest::GetBlockHeaders { peer_id, request, response });
                };
                let mut headers = vec![first.header().clone()];
                // Ancestors of the side block, from the engine's blocks or the provider: the
                // walk the provider would do by hash. Any other shape answers the origin only.
                if request.skip == 0 && matches!(request.direction, HeadersDirection::Falling) {
                    let mut size = headers[0].length();
                    let mut parent = first.header().parent_hash;
                    while headers.len() < (request.limit as usize).min(MAX_SERVE)
                        && size <= SOFT_RESPONSE_LIMIT
                    {
                        let header = match self.side.get(parent) {
                            Some(block) => block.header().clone(),
                            None => match self.provider.header(parent) {
                                Ok(Some(header)) => header,
                                _ => break,
                            },
                        };
                        size += header.length();
                        parent = header.parent_hash;
                        headers.push(header);
                    }
                }
                let _ = response.send(Ok(BlockHeaders(headers)));
                None
            }
            IncomingEthRequest::GetBlockBodies { peer_id, request, response } => {
                if !request.0.iter().any(|hash| self.side_block(*hash).is_some()) {
                    return Some(IncomingEthRequest::GetBlockBodies { peer_id, request, response });
                }
                let mut bodies = Vec::new();
                let mut size = 0;
                for hash in &request.0 {
                    let body = match self.side.get(*hash) {
                        Some(block) => block.body().clone(),
                        None => match self.provider.block_by_hash(*hash) {
                            Ok(Some(block)) => block.body,
                            _ => break,
                        },
                    };
                    size += body.length();
                    bodies.push(body);
                    if bodies.len() >= MAX_SERVE || size > SOFT_RESPONSE_LIMIT {
                        break;
                    }
                }
                let _ = response.send(Ok(BlockBodies(bodies)));
                None
            }
            other => Some(other),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use etc_engine::test_utils::{chain, insert_canonical, test_factory, TestFactory};
    use reth_eth_wire::{EthNetworkPrimitives, GetBlockBodies, GetBlockHeaders};
    use reth_network_api::PeerId;
    use tokio::sync::oneshot;

    type Request = IncomingEthRequest<EthNetworkPrimitives>;

    /// A server over a chain of 4 blocks with the sibling of block 2 held as a side block.
    fn server() -> (SideBlockServer<TestFactory, EthNetworkPrimitives>, B256, B256) {
        let factory = test_factory();
        let canonical = chain(None, &[100; 4], 0);
        insert_canonical(&factory, &canonical);
        let sibling = chain(Some(&canonical[1]), &[100], 1).remove(0);
        let block = Block { header: sibling.clone_header(), body: BlockBody::default() };
        let side = SideLookup::default();
        let held = sibling.hash();
        let recovered = Arc::new(RecoveredBlock::new_unhashed(block, vec![]));
        side.set(move |hash| (hash == held).then(|| recovered.clone()));
        let (_, incoming) = mpsc::channel(1);
        let (inner, _) = mpsc::channel(1);
        let server = SideBlockServer::new(factory, side, incoming, inner);
        (server, sibling.hash(), canonical[3].hash())
    }

    type Answer = oneshot::Receiver<reth_network_p2p::error::RequestResult<BlockHeaders>>;

    fn headers(start: BlockHashOrNumber) -> (Request, Answer) {
        let (response, rx) = oneshot::channel();
        let direction = HeadersDirection::Rising;
        let request = GetBlockHeaders { start_block: start, limit: 1, skip: 0, direction };
        let peer_id = PeerId::random();
        (IncomingEthRequest::GetBlockHeaders { peer_id, request, response }, rx)
    }

    #[test]
    fn a_header_by_hash_of_a_side_block_is_served_and_the_rest_is_passed_on() {
        let (server, side, canonical) = server();
        let (request, mut rx) = headers(side.into());
        assert!(server.serve(request).is_none());
        assert_eq!(rx.try_recv().unwrap().unwrap().0.len(), 1);
        // A canonical hash and a number are Reth's.
        for start in [canonical.into(), 1u64.into(), B256::repeat_byte(9).into()] {
            let (request, _rx) = headers(start);
            assert!(server.serve(request).is_some());
        }
    }

    #[test]
    fn bodies_of_a_side_block_and_a_canonical_one_are_served_together() {
        let (server, side, canonical) = server();
        let (response, mut rx) = oneshot::channel();
        let request = GetBlockBodies(vec![side, canonical, B256::repeat_byte(9), side]);
        let peer_id = PeerId::random();
        let incoming = IncomingEthRequest::GetBlockBodies { peer_id, request, response };
        assert!(server.serve(incoming).is_none());
        // Like Reth's: the answer ends at the first block nobody has.
        assert_eq!(rx.try_recv().unwrap().unwrap().0.len(), 2);

        let (response, _rx) = oneshot::channel();
        let request = GetBlockBodies(vec![canonical]);
        let peer_id = PeerId::random();
        let incoming = IncomingEthRequest::GetBlockBodies { peer_id, request, response };
        assert!(server.serve(incoming).is_some());
    }
}

//! The mining gate: whether the node serves work on its head. Closed while the driver syncs, while
//! a backfill run is active and while the head's total difficulty is not indexed; open otherwise.
//! The driver's latch decides which phase it publishes; here `Idle` and `Latched` are alike.

use alloy_consensus::Header;
use alloy_primitives::B256;
use etc_engine::td::TdStore;
use etc_sync::{link::DriverEnd, local::SyncPhase};
use reth_primitives_traits::SealedHeader;
use reth_provider::{
    BlockHashReader, BlockNumReader, DatabaseProviderFactory, HeaderProvider, ProviderResult,
};
use tokio::sync::watch;
use tracing::{debug, warn};

/// What the gate and the service read from the chain.
pub trait ChainIndex {
    /// `true` when the total difficulty of the block `hash` is stored.
    fn is_indexed(&self, hash: B256) -> ProviderResult<bool>;

    /// The canonical head, `None` when unknown. A head reached by backfill has no notification.
    fn canonical_head(&self) -> ProviderResult<Option<SealedHeader>>;
}

/// The node's [`ChainIndex`]: the total-difficulty table and the provider's canonical head.
#[derive(Debug)]
pub struct NodeChain<P> {
    tds: TdStore<P>,
    provider: P,
}

impl<P> NodeChain<P>
where
    P: DatabaseProviderFactory + HeaderProvider + BlockHashReader + BlockNumReader + Clone,
{
    /// The chain as `provider` reads it.
    pub fn new(provider: P) -> Self {
        Self { tds: TdStore::new(provider.clone()), provider }
    }
}

impl<P> ChainIndex for NodeChain<P>
where
    P: DatabaseProviderFactory
        + HeaderProvider<Header = Header>
        + BlockHashReader
        + BlockNumReader,
{
    fn is_indexed(&self, hash: B256) -> ProviderResult<bool> {
        Ok(self.tds.header_td(hash)?.is_some())
    }

    fn canonical_head(&self) -> ProviderResult<Option<SealedHeader>> {
        let number = self.provider.best_block_number()?;
        self.provider.sealed_header(number)
    }
}

/// Why the gate is closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Closed {
    /// The driver resolves a peer's head or follows a sync target.
    Syncing,
    /// A backfill run is queued or running.
    Backfill,
    /// The head's total difficulty is not indexed yet (or could not be read).
    TdMissing,
}

/// The gate evaluator. The service calls [`Gate::is_open`] at each new head and every second; the
/// result is published in a `watch` for `eth_mining` and `eth_getWork`.
#[derive(Debug)]
pub struct Gate<T> {
    phase: watch::Receiver<SyncPhase>,
    // Read straight from the atomic: the backfill raises it before the driver's tick notices.
    link: DriverEnd,
    tds: T,
    open: watch::Sender<bool>,
}

impl<T: ChainIndex> Gate<T> {
    /// A gate over the driver's `phase`, the `link`'s active flag and the `tds` index. It starts
    /// closed until the first evaluation.
    pub fn new(phase: watch::Receiver<SyncPhase>, link: DriverEnd, tds: T) -> Self {
        Self { phase, link, tds, open: watch::channel(false).0 }
    }

    /// The published result, `true` while open.
    pub fn subscribe(&self) -> watch::Receiver<bool> {
        self.open.subscribe()
    }

    /// Evaluates the gate on the head `head` and publishes the result.
    pub fn is_open(&self, head: B256) -> bool {
        let closed = self.closed(head);
        let open = closed.is_none();
        self.open.send_if_modified(|published| {
            let changed = *published != open;
            if changed {
                debug!(target: "etc::mining", %head, ?closed, "mining gate {}", if open { "opened" } else { "closed" });
            }
            *published = open;
            changed
        });
        open
    }

    /// The chain's canonical head, `None` when unknown or unreadable (logged).
    pub fn canonical_head(&self) -> Option<SealedHeader> {
        self.tds.canonical_head().unwrap_or_else(|err| {
            warn!(target: "etc::mining", %err, "cannot read the canonical head");
            None
        })
    }

    /// Why the gate is closed on `head`, or `None` when it is open.
    pub fn closed(&self, head: B256) -> Option<Closed> {
        if *self.phase.borrow() == SyncPhase::Syncing {
            return Some(Closed::Syncing);
        }
        if self.link.is_active() {
            return Some(Closed::Backfill);
        }
        match self.tds.is_indexed(head) {
            Ok(true) => None,
            Ok(false) => Some(Closed::TdMissing),
            Err(err) => {
                warn!(target: "etc::mining", %head, %err, "cannot read the head's total difficulty");
                Some(Closed::TdMissing)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use etc_consensus::RequiredBlocks;
    use etc_sync::link::{self, BackfillEnd};
    use reth_stages_api::PipelineTarget;
    use std::collections::HashSet;

    const HEAD: B256 = B256::repeat_byte(0x11);

    struct Indexed(HashSet<B256>);

    impl ChainIndex for Indexed {
        fn is_indexed(&self, hash: B256) -> ProviderResult<bool> {
            Ok(self.0.contains(&hash))
        }

        fn canonical_head(&self) -> ProviderResult<Option<SealedHeader>> {
            Ok(None)
        }
    }

    fn indexed() -> Indexed {
        Indexed(HashSet::from([HEAD]))
    }

    fn gate(
        phase: SyncPhase,
        tds: Indexed,
    ) -> (Gate<Indexed>, watch::Sender<SyncPhase>, BackfillEnd) {
        let (phase_tx, phase_rx) = watch::channel(phase);
        let (driver, backfill) = link::pair(RequiredBlocks::default());
        (Gate::new(phase_rx, driver, tds), phase_tx, backfill)
    }

    #[test]
    fn closed_while_syncing() {
        let (gate, phase, _backfill) = gate(SyncPhase::Syncing, indexed());
        assert!(!gate.is_open(HEAD));
        assert_eq!(gate.closed(HEAD), Some(Closed::Syncing));
        phase.send_replace(SyncPhase::Idle);
        assert!(gate.is_open(HEAD));
        phase.send_replace(SyncPhase::Syncing);
        assert!(!gate.is_open(HEAD));
    }

    #[test]
    fn open_when_idle_with_an_indexed_td() {
        let (gate, _phase, _backfill) = gate(SyncPhase::Idle, indexed());
        let published = gate.subscribe();
        assert!(!*published.borrow());
        assert!(gate.is_open(HEAD));
        assert!(*published.borrow());
    }

    #[test]
    fn closed_while_the_head_td_is_missing() {
        let (gate, _phase, _backfill) = gate(SyncPhase::Latched, Indexed(HashSet::new()));
        assert!(!gate.is_open(HEAD));
        assert_eq!(gate.closed(HEAD), Some(Closed::TdMissing));
        assert!(!*gate.subscribe().borrow());
    }

    #[test]
    fn closed_during_a_backfill_run_even_after_the_latch() {
        let (gate, _phase, backfill) = gate(SyncPhase::Latched, indexed());
        let published = gate.subscribe();
        assert!(gate.is_open(HEAD));
        let run = backfill.begin(PipelineTarget::Sync(HEAD));
        assert!(!gate.is_open(HEAD));
        assert_eq!(gate.closed(HEAD), Some(Closed::Backfill));
        assert!(!*published.borrow());
        run.finish(None);
        assert!(gate.is_open(HEAD));
        assert!(*published.borrow());
    }

    #[test]
    fn open_after_the_latch_without_backfill() {
        let (gate, phase, _backfill) = gate(SyncPhase::Syncing, indexed());
        assert!(!gate.is_open(HEAD));
        phase.send_replace(SyncPhase::Latched);
        assert!(gate.is_open(HEAD));
    }

    #[test]
    fn idle_with_an_indexed_td_and_no_backfill_is_open() {
        // The driver's phase at boot, before any peer: the node mines on its head.
        let (blocks, _input) = etc_sync::local::pair(1);
        let (driver, _backfill) = link::pair(RequiredBlocks::default());
        let gate = Gate::new(blocks.sync_phase(), driver, indexed());
        assert!(gate.is_open(HEAD));
        assert_eq!(gate.closed(HEAD), None);
    }
}

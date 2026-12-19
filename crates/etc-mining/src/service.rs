//! The template service: one task keeps a template on the canonical head (while mining an empty
//! one first, served only as work), rebuilt on the recommit timer and, while mining, on a new
//! uncle candidate. With `--mine` and the gate open each template is also served as work.

use crate::{
    gate::{ChainIndex, Gate},
    hashrate::HashrateTable,
    template::{BuiltTemplate, Interrupt, TemplateBuilder, TemplateError, TemplateParent},
    work::WorkRegistry,
    MinerGasPrice, MiningConfig,
};
use alloy_consensus::Header;
use alloy_primitives::{Address, TxHash, B256};
use etc_chainspec::EtcChainSpec;
use etc_consensus::EtcConsensus;
use etc_sync::{
    link::unix_now,
    local::{LocalBlocks, LocalCounts, UncleCandidates},
};
use reth_chain_state::{CanonStateNotification, CanonStateNotifications};
use reth_ethereum_primitives::TransactionSigned;
use reth_primitives_traits::SealedHeader;
use reth_storage_api::StateProviderFactory;
use reth_transaction_pool::{PoolTransaction, TransactionPool};
use std::{
    future::Future,
    pin::pin,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::{broadcast::error::RecvError, mpsc, watch},
    time::{interval, sleep_until, Instant as TimerInstant, MissedTickBehavior},
};
use tracing::{debug, info, warn};

/// How often the gate is evaluated besides each new head.
pub const GATE_CHECK: Duration = Duration::from_secs(1);
/// How often stale work, old uncle candidates and old hash rates are dropped.
pub const PRUNE_INTERVAL: Duration = Duration::from_secs(5);
/// The longest the adaptive recommit interval grows to.
pub const MAX_RECOMMIT: Duration = Duration::from_secs(15);
/// The weight of one adjustment of the recommit interval.
const ADJUST_RATIO: f64 = 0.1;
/// Added to the target when the interval grows, taken from it when it shrinks.
const ADJUST_BIAS: Duration = Duration::from_millis(200);

/// What the service needs from the node to build a template. [`NodeTemplates`] is the node's.
pub trait TemplateSource: Send + Sync + 'static {
    /// The uncles of a block on `parent` from `candidates`, `etherbase`'s first. Blocking.
    fn select_uncles(
        &self,
        parent: &SealedHeader,
        candidates: Vec<SealedHeader>,
        etherbase: Option<Address>,
    ) -> Vec<Header>;

    /// Builds a template as [`TemplateBuilder::build`] does. Blocking.
    fn build(
        &self,
        parent: &TemplateParent,
        uncles: &[Header],
        config: &MiningConfig,
        price: &MinerGasPrice,
        with_txs: bool,
        interrupt: &Interrupt,
    ) -> Result<BuiltTemplate, TemplateError>;

    /// Builds the Etchash cache of `number`'s epoch, so verifying a solution does not wait for
    /// it. Blocking.
    fn warm_seal_cache(&self, number: u64);

    /// Called when work on block `number` is published for sealing.
    fn work_published(&self, _number: u64) {}
}

/// The node's [`TemplateSource`]: the template builder and the consensus rules.
#[derive(Debug)]
pub struct NodeTemplates<Provider, Pool> {
    builder: TemplateBuilder<Provider, Pool>,
    consensus: Arc<EtcConsensus<EtcChainSpec>>,
}

impl<Provider, Pool> NodeTemplates<Provider, Pool> {
    /// Templates from `builder`, with uncles selected and caches warmed by `consensus`.
    pub const fn new(
        builder: TemplateBuilder<Provider, Pool>,
        consensus: Arc<EtcConsensus<EtcChainSpec>>,
    ) -> Self {
        Self { builder, consensus }
    }
}

impl<Provider, Pool> TemplateSource for NodeTemplates<Provider, Pool>
where
    Provider: StateProviderFactory + Send + Sync + 'static,
    Pool: TransactionPool<Transaction: PoolTransaction<Consensus = TransactionSigned>> + 'static,
{
    fn select_uncles(
        &self,
        parent: &SealedHeader,
        candidates: Vec<SealedHeader>,
        etherbase: Option<Address>,
    ) -> Vec<Header> {
        self.consensus.select_uncles(parent, candidates, etherbase)
    }

    fn build(
        &self,
        parent: &TemplateParent,
        uncles: &[Header],
        config: &MiningConfig,
        price: &MinerGasPrice,
        with_txs: bool,
        interrupt: &Interrupt,
    ) -> Result<BuiltTemplate, TemplateError> {
        self.builder.build(parent, uncles, config, price, with_txs, interrupt)
    }

    fn warm_seal_cache(&self, number: u64) {
        self.consensus.warm_seal_cache(number);
    }

    fn work_published(&self, number: u64) {
        self.consensus.warn_pre_atlantis_receipts(number, true);
    }
}

/// Where the driver's counts of the node's own blocks come from.
pub trait LocalCountsSource: Send + Sync + 'static {
    /// The counts so far.
    fn counts(&self) -> LocalCounts;
}

impl LocalCountsSource for LocalBlocks {
    fn counts(&self) -> LocalCounts {
        self.stats()
    }
}

/// Everything the service is built from.
#[derive(Debug)]
pub struct ServiceInputs<S, T, L> {
    /// Builds templates.
    pub source: S,
    /// Where templates and work are published.
    pub registry: WorkRegistry,
    /// Whether the node serves work on its head.
    pub gate: Gate<T>,
    /// The blocks a template may take as uncles.
    pub candidates: UncleCandidates,
    /// The driver's counts of mined blocks.
    pub local: L,
    /// Pruned on the service's tick.
    pub hashrate: HashrateTable,
    /// The mining configuration.
    pub config: MiningConfig,
    /// The miner's minimum gas price.
    pub price: MinerGasPrice,
    /// `--mine`: serve work. Without it templates carry a zero coinbase and no work is served.
    pub mine: bool,
    /// Canonical-state notifications.
    pub heads: CanonStateNotifications,
    /// Hashes of transactions entering the pool's pending set.
    pub new_txs: mpsc::Receiver<TxHash>,
    /// The canonical head when the service starts.
    pub head: SealedHeader,
}

/// The template service. [`Self::run`] is the task.
#[derive(Debug)]
pub struct MiningService<S, T, L> {
    core: Core<S, T, L>,
    heads: CanonStateNotifications,
    new_txs: mpsc::Receiver<TxHash>,
    results: mpsc::UnboundedReceiver<(u64, BuildOutcome)>,
}

impl<S: TemplateSource, T: ChainIndex, L: LocalCountsSource> MiningService<S, T, L> {
    /// A service over `inputs`; nothing runs until [`Self::run`].
    pub fn new(inputs: ServiceInputs<S, T, L>) -> Self {
        let ServiceInputs {
            source,
            registry,
            gate,
            candidates,
            local,
            hashrate,
            config,
            price,
            mine,
            heads,
            new_txs,
            head,
        } = inputs;
        let etherbase = mine.then(|| config.etherbase());
        let build_config = if mine {
            config.clone()
        } else {
            MiningConfig::new(
                Address::ZERO,
                config.extra_data().clone(),
                Some(config.recommit()),
                Some(config.gas_limit_target()),
                Some(config.gas_price()),
                config.noverify(),
            )
        };
        let (results_tx, results) = mpsc::unbounded_channel();
        let initial = local.counts();
        let core = Core {
            source: Arc::new(source),
            registry,
            gate,
            candidates,
            local,
            hashrate,
            config: Arc::new(build_config),
            price,
            mine,
            etherbase,
            head_number: watch::channel(head.number).0,
            head,
            parent: None,
            serving: false,
            awaiting_head: false,
            next_id: 0,
            running: None,
            current_uncles: None,
            new_txs: false,
            resubmit_pending: false,
            side_pending: false,
            cadence: Cadence::new(config.recommit()),
            recommit_at: None,
            warmed: None,
            results: results_tx,
            last_local: initial,
            #[cfg(test)]
            stats: watch::channel(ServiceStats { templates: 0, local: initial }).0,
        };
        Self { core, heads, new_txs, results }
    }

    /// The head number, for the submitter's age check.
    pub fn head_number(&self) -> watch::Receiver<u64> {
        self.core.head_number.subscribe()
    }

    /// Runs until `shutdown` completes or the notifications end.
    pub async fn run(self, shutdown: impl Future<Output = ()>) {
        let Self { mut core, mut heads, mut new_txs, mut results } = self;
        let mut shutdown = pin!(shutdown);
        let mut gate_check = interval(GATE_CHECK);
        gate_check.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut prune = interval(PRUNE_INTERVAL);
        prune.set_missed_tick_behavior(MissedTickBehavior::Delay);
        prune.reset();
        let candidates = core.candidates.clone();
        let mut txs_open = true;

        core.check_gate();
        loop {
            let recommit_at = core.recommit_at;
            tokio::select! {
                biased;
                () = &mut shutdown => break,
                notification = heads.recv() => match notification {
                    Ok(notification) => core.on_notification(notification),
                    Err(RecvError::Lagged(skipped)) => {
                        warn!(target: "etc::mining", skipped, "missed canonical-state notifications");
                    }
                    Err(RecvError::Closed) => break,
                },
                Some((id, outcome)) = results.recv() => core.on_result(id, outcome),
                _ = gate_check.tick() => core.check_gate(),
                _ = prune.tick() => core.prune(),
                () = sleep_until(recommit_at.unwrap_or_else(TimerInstant::now)),
                    if recommit_at.is_some() => core.on_recommit(),
                tx = new_txs.recv(), if txs_open => match tx {
                    Some(_) => {
                        while new_txs.try_recv().is_ok() {}
                        core.new_txs = true;
                    }
                    None => txs_open = false,
                },
                () = candidates.notified() => core.on_candidate(),
            }
        }
        core.discard_running();
        debug!(target: "etc::mining", "template service stopped");
    }
}

/// What a build job returns.
#[derive(Debug)]
enum BuildOutcome {
    /// The block would carry the same uncles as the current template: nothing was built.
    Unchanged,
    /// The built template and how long it took.
    Built(Box<BuiltTemplate>, Duration),
    /// The build failed.
    Failed(TemplateError),
    /// The build panicked.
    Panicked,
}

/// Sends a build's outcome; dropped unsent (a panic), it reports [`BuildOutcome::Panicked`] so
/// the service does not wait on the build forever.
struct Report {
    id: u64,
    results: Option<mpsc::UnboundedSender<(u64, BuildOutcome)>>,
}

impl Report {
    fn send(mut self, outcome: BuildOutcome) {
        if let Some(results) = self.results.take() {
            let _ = results.send((self.id, outcome));
        }
    }
}

impl Drop for Report {
    fn drop(&mut self) {
        if let Some(results) = self.results.take() {
            let _ = results.send((self.id, BuildOutcome::Panicked));
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Empty,
    Full,
}

#[derive(Debug)]
struct Running {
    id: u64,
    kind: Kind,
    interrupt: Arc<Interrupt>,
    /// Stopped by the recommit timer: kept, and the interval grows.
    resubmitted: bool,
    /// The new-transactions flag this build cleared, restored when it builds nothing.
    took_txs: bool,
}

/// The adaptive recommit interval.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Cadence {
    min: Duration,
    interval: Duration,
}

impl Cadence {
    const fn new(min: Duration) -> Self {
        Self { min, interval: min }
    }

    /// After a build the timer interrupted, having filled `ratio` of the gas limit.
    fn grow(&mut self, ratio: f64) {
        let prev = self.interval.as_secs_f64();
        let target = prev / ratio.max(0.1);
        let next =
            ADJUST_RATIO.mul_add(target + ADJUST_BIAS.as_secs_f64(), prev * (1.0 - ADJUST_RATIO));
        self.interval = Duration::from_secs_f64(next.min(MAX_RECOMMIT.as_secs_f64()));
    }

    /// After a build that ran out of transactions before the timer.
    fn shrink(&mut self) {
        let prev = self.interval.as_secs_f64();
        let next = ADJUST_RATIO.mul_add(
            self.min.as_secs_f64() - ADJUST_BIAS.as_secs_f64(),
            prev * (1.0 - ADJUST_RATIO),
        );
        self.interval = Duration::from_secs_f64(next.max(self.min.as_secs_f64()));
    }
}

#[derive(Debug)]
struct Core<S, T, L> {
    source: Arc<S>,
    registry: WorkRegistry,
    gate: Gate<T>,
    candidates: UncleCandidates,
    local: L,
    hashrate: HashrateTable,
    /// The configuration templates are built with (zero coinbase without `--mine`).
    config: Arc<MiningConfig>,
    price: MinerGasPrice,
    mine: bool,
    etherbase: Option<Address>,
    head: SealedHeader,
    head_number: watch::Sender<u64>,
    /// The head and its arrival time, while the gate is open.
    parent: Option<TemplateParent>,
    /// Whether a slot holds something since the last close.
    serving: bool,
    /// After a revert: the gate stays closed until the next head names the new tip.
    awaiting_head: bool,
    next_id: u64,
    running: Option<Running>,
    /// The uncles of the published template.
    current_uncles: Option<Vec<B256>>,
    new_txs: bool,
    resubmit_pending: bool,
    side_pending: bool,
    cadence: Cadence,
    recommit_at: Option<TimerInstant>,
    warmed: Option<u64>,
    results: mpsc::UnboundedSender<(u64, BuildOutcome)>,
    /// The driver's counts at the last prune tick, the base of the metric deltas.
    last_local: LocalCounts,
    #[cfg(test)]
    stats: watch::Sender<ServiceStats>,
}

impl<S: TemplateSource, T: ChainIndex, L: LocalCountsSource> Core<S, T, L> {
    fn on_notification(&mut self, notification: CanonStateNotification) {
        if let CanonStateNotification::Reorg { old, .. } = &notification {
            self.candidates.insert_many(old.headers());
        }
        match notification.tip_checked() {
            // The chain's current head, which may already be past the notified tip.
            Some(tip) => {
                let head = self.gate.canonical_head().unwrap_or_else(|| tip.clone_sealed_header());
                self.on_head(head);
            }
            None => {
                // A revert names no new head: stop serving work on a block that left the chain.
                warn!(target: "etc::mining", "canonical chain reverted, waiting for the next head");
                self.close();
                self.awaiting_head = true;
            }
        }
    }

    fn on_head(&mut self, head: SealedHeader) {
        if head.hash() == self.head.hash() && self.parent.is_some() {
            return;
        }
        self.discard_running();
        self.awaiting_head = false;
        self.head_number.send_replace(head.number);
        self.head = head;
        self.parent = None;
        self.current_uncles = None;
        self.update_gate();
    }

    /// Follows the chain's head, then evaluates the gate. A head reached by backfill comes with
    /// no notification, so the head is read from the chain rather than only notified.
    fn check_gate(&mut self) {
        match self.gate.canonical_head() {
            Some(head) if head.hash() != self.head.hash() => self.on_head(head),
            _ => self.update_gate(),
        }
    }

    /// Evaluates the gate on the head: opening builds on it, closing clears the slots.
    fn update_gate(&mut self) {
        let open = !self.awaiting_head && self.gate.is_open(self.head.hash());
        match (open, self.parent.is_some()) {
            (true, false) => {
                self.parent = Some(TemplateParent::new(self.head.clone(), unix_now()));
                self.start(self.first_kind(), None);
            }
            // A new head clears `parent` first, so the slots tell whether there is work to drop.
            (false, _) if self.parent.is_some() || self.serving => self.close(),
            _ => {}
        }
    }

    /// The first build on a head. The empty block is only for sealing: without `--mine` go
    /// straight to full.
    const fn first_kind(&self) -> Kind {
        if self.mine {
            Kind::Empty
        } else {
            Kind::Full
        }
    }

    /// Clears the slots when nothing has been published for the head: they still hold the
    /// previous head's work, which must not be served. A failed build on the head calls it.
    fn drop_stale(&mut self) {
        if self.current_uncles.is_some() {
            return;
        }
        self.serving = false;
        self.registry.publish_work(None);
        self.registry.publish_template(None);
    }

    fn close(&mut self) {
        self.discard_running();
        self.parent = None;
        self.current_uncles = None;
        self.recommit_at = None;
        self.serving = false;
        self.registry.publish_work(None);
        self.registry.publish_template(None);
    }

    fn discard_running(&mut self) {
        if let Some(running) = self.running.take() {
            running.interrupt.discard();
        }
        self.resubmit_pending = false;
    }

    /// Starts a build on the head. With `unless_uncles`, the build is skipped when the selected
    /// uncles are those.
    fn start(&mut self, kind: Kind, unless_uncles: Option<Vec<B256>>) {
        let Some(parent) = self.parent.clone() else { return };
        self.next_id += 1;
        let id = self.next_id;
        let interrupt = Arc::new(Interrupt::default());
        // Cleared now so transactions arriving during the build set it again.
        let took_txs = kind == Kind::Full && std::mem::take(&mut self.new_txs);
        self.running =
            Some(Running { id, kind, interrupt: interrupt.clone(), resubmitted: false, took_txs });
        self.side_pending = false;
        self.recommit_at = Some(TimerInstant::now() + self.cadence.interval);

        let source = self.source.clone();
        let candidates = self.candidates.snapshot();
        let (config, price, etherbase) = (self.config.clone(), self.price.clone(), self.etherbase);
        let report = Report { id, results: Some(self.results.clone()) };
        tokio::task::spawn_blocking(move || {
            let started = Instant::now();
            let uncles = source.select_uncles(parent.header(), candidates, etherbase);
            let outcome = if unless_uncles.is_some_and(|current| current == hashes(&uncles)) {
                BuildOutcome::Unchanged
            } else {
                let with_txs = kind == Kind::Full;
                match source.build(&parent, &uncles, &config, &price, with_txs, &interrupt) {
                    Ok(template) => BuildOutcome::Built(Box::new(template), started.elapsed()),
                    Err(err) => BuildOutcome::Failed(err),
                }
            };
            report.send(outcome);
        });
    }

    fn on_result(&mut self, id: u64, outcome: BuildOutcome) {
        let Some(running) = self.running.take_if(|running| running.id == id) else {
            // A build discarded for a new head or a closed gate.
            return;
        };
        if !matches!(outcome, BuildOutcome::Built(..)) {
            self.new_txs |= running.took_txs;
        }
        match outcome {
            BuildOutcome::Unchanged => {}
            BuildOutcome::Failed(err) => {
                warn!(target: "etc::mining", %err, number = self.head.number + 1, "template build failed");
                self.drop_stale();
            }
            BuildOutcome::Panicked => {
                let number = self.head.number + 1;
                warn!(target: "etc::mining", number, "template build panicked");
                self.drop_stale();
            }
            BuildOutcome::Built(template, elapsed) => {
                if running.kind == Kind::Full {
                    if template.interrupted && running.resubmitted {
                        let block = &template.block;
                        self.cadence.grow(block.gas_used as f64 / block.gas_limit.max(1) as f64);
                    } else if !template.interrupted {
                        self.cadence.shrink();
                    }
                }
                metrics::histogram!("etc_mining_template_build_seconds")
                    .record(elapsed.as_secs_f64());
                self.publish(*template, running.kind);
            }
        }
        if running.kind == Kind::Empty || std::mem::take(&mut self.resubmit_pending) {
            self.start(Kind::Full, None);
        } else if self.side_pending {
            self.on_candidate();
        }
    }

    /// Publishes a build: as work while mining, and as the template unless it is the empty block,
    /// which is only for sealing.
    fn publish(&mut self, template: BuiltTemplate, kind: Kind) {
        let block = Arc::new(template.block);
        let number = block.header().number;
        self.current_uncles = Some(hashes(&block.body().ommers));
        self.serving = true;
        if kind == Kind::Full {
            self.registry.publish_template(Some(block.clone()));
        }
        if self.mine {
            let work = self.registry.insert(block);
            self.registry.publish_work(Some(work));
            self.source.work_published(number);
            if self.warmed != Some(number) {
                self.warmed = Some(number);
                let source = self.source.clone();
                tokio::task::spawn_blocking(move || source.warm_seal_cache(number));
            }
        }
        metrics::counter!("etc_mining_templates_built_total").increment(1);
        #[cfg(test)]
        self.stats.send_modify(|stats| stats.templates += 1);
    }

    /// The recommit timer: rebuild with transactions if any arrived since the last build, and
    /// build again on a head whose builds all failed, which has nothing published.
    fn on_recommit(&mut self) {
        self.recommit_at = Some(TimerInstant::now() + self.cadence.interval);
        if self.parent.is_none() {
            return;
        }
        if self.running.is_none() && self.current_uncles.is_none() {
            self.start(self.first_kind(), None);
            return;
        }
        if !self.new_txs {
            return;
        }
        match &mut self.running {
            Some(running) if running.kind == Kind::Full => {
                running.interrupt.stop();
                running.resubmitted = true;
                self.resubmit_pending = true;
            }
            // The full build after the empty one takes them.
            Some(_) => {}
            None => self.start(Kind::Full, None),
        }
    }

    /// A new uncle candidate: while mining, rebuild while the template has fewer than two uncles.
    fn on_candidate(&mut self) {
        if !self.mine {
            return;
        }
        self.side_pending = true;
        if self.running.is_some() {
            return;
        }
        self.side_pending = false;
        match &self.current_uncles {
            Some(current) if current.len() < 2 => {
                let current = current.clone();
                self.start(Kind::Full, Some(current));
            }
            _ => {}
        }
    }

    fn prune(&mut self) {
        let head = self.head.number;
        self.registry.prune(head);
        self.candidates.prune(head);
        self.hashrate.prune(Instant::now());

        let counts = self.local.counts();
        let last = std::mem::replace(&mut self.last_local, counts);
        let add =
            |name: &'static str, label: &'static str, value: &'static str, now: u64, then: u64| {
                if now > then {
                    metrics::counter!(name, label => value).increment(now - then);
                }
            };
        add("etc_mining_blocks_mined_total", "as", "head", counts.head, last.head);
        add("etc_mining_blocks_mined_total", "as", "side", counts.side, last.side);
        let dropped = [
            ("already_held", counts.already_held, last.already_held),
            ("backfill", counts.dropped_backfill, last.dropped_backfill),
            ("missing_parent", counts.missing_parent, last.missing_parent),
            ("failed", counts.failed, last.failed),
        ];
        for (reason, now, then) in dropped {
            add("etc_mining_local_blocks_dropped_total", "reason", reason, now, then);
        }
        if counts.head > last.head || counts.side > last.side {
            info!(target: "etc::mining", head = counts.head, side = counts.side, "mined blocks imported");
        }
        #[cfg(test)]
        self.stats.send_if_modified(|stats| {
            let changed = stats.local != counts;
            stats.local = counts;
            changed
        });
    }
}

fn hashes(headers: &[Header]) -> Vec<B256> {
    headers.iter().map(Header::hash_slow).collect()
}

/// What the service has done so far, published on each prune tick.
#[cfg(test)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ServiceStats {
    /// Templates published.
    pub templates: u64,
    /// The driver's counts of mined blocks, as last read.
    pub local: LocalCounts,
}

#[cfg(test)]
impl<S: TemplateSource, T: ChainIndex, L: LocalCountsSource> MiningService<S, T, L> {
    /// What the service has done, for tests.
    pub fn stats(&self) -> watch::Receiver<ServiceStats> {
        self.core.stats.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::template::TemplateError;
    use alloy_primitives::{address, Bytes, U256};
    use etc_consensus::RequiredBlocks;
    use etc_etchash::EpochSchedule;
    use etc_sync::{link, local::SyncPhase};
    use reth_ethereum_primitives::{Block, BlockBody};
    use reth_primitives_traits::{RecoveredBlock, SealedBlock};
    use reth_provider::{Chain, ExecutionOutcome, ProviderResult};
    use reth_transaction_pool::test_utils::{testing_pool, MockTransaction, TestPool};
    use std::{
        collections::BTreeMap,
        sync::{
            atomic::{AtomicBool, AtomicU64, Ordering},
            Mutex,
        },
    };
    use tokio::{sync::broadcast, task::JoinHandle, time::sleep};

    const ETHERBASE: Address = address!("0x00000000000000000000000000000000000000e0");
    const OTHER: Address = address!("0x00000000000000000000000000000000000000f0");
    const GAS_LIMIT: u64 = 1_000_000;
    /// How long, on the paused clock, a test waits for a slot.
    const WAIT: Duration = Duration::from_secs(60);

    /// One call to the fake builder.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Call {
        number: u64,
        timestamp: u64,
        with_txs: bool,
        uncles: usize,
        cancelled: bool,
    }

    /// A builder that records its calls, holds full builds while asked to, fills
    /// `fill_permille` of the gas limit, panics on the next `panics` full builds and fails every
    /// build while `failing`.
    #[derive(Debug, Default)]
    struct FakeSource {
        calls: Mutex<Vec<Call>>,
        hold: AtomicBool,
        panics: AtomicU64,
        failing: AtomicBool,
        started: AtomicU64,
        fill_permille: AtomicU64,
        warmed: Mutex<Vec<u64>>,
        published: Mutex<Vec<u64>>,
    }

    impl FakeSource {
        fn calls(&self) -> Vec<Call> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl TemplateSource for Arc<FakeSource> {
        fn select_uncles(
            &self,
            parent: &SealedHeader,
            candidates: Vec<SealedHeader>,
            _etherbase: Option<Address>,
        ) -> Vec<Header> {
            candidates
                .into_iter()
                .filter(|c| c.number < parent.number + 1 && c.number + 7 > parent.number + 1)
                .take(2)
                .map(SealedHeader::into_header)
                .collect()
        }

        fn build(
            &self,
            parent: &TemplateParent,
            uncles: &[Header],
            config: &MiningConfig,
            _price: &MinerGasPrice,
            with_txs: bool,
            interrupt: &Interrupt,
        ) -> Result<BuiltTemplate, TemplateError> {
            self.started.fetch_add(1, Ordering::SeqCst);
            let panics = &self.panics;
            if with_txs &&
                panics
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok()
            {
                panic!("a failing build");
            }
            if self.failing.load(Ordering::SeqCst) {
                return Err(TemplateError::Discarded);
            }
            while with_txs && self.hold.load(Ordering::SeqCst) && !interrupt.is_stopped() {
                std::thread::sleep(Duration::from_millis(1));
            }
            let cancelled = interrupt.is_stopped();
            self.calls.lock().unwrap().push(Call {
                number: parent.header().number + 1,
                timestamp: parent.timestamp(),
                with_txs,
                uncles: uncles.len(),
                cancelled,
            });
            let fill = if with_txs { self.fill_permille.load(Ordering::SeqCst) } else { 0 };
            let header = Header {
                parent_hash: parent.header().hash(),
                number: parent.header().number + 1,
                timestamp: parent.timestamp(),
                beneficiary: config.etherbase(),
                difficulty: U256::from(1000),
                gas_limit: GAS_LIMIT,
                gas_used: GAS_LIMIT * fill / 1000,
                extra_data: Bytes::from_static(if with_txs { b"full" } else { b"empty" }),
                ..Default::default()
            };
            let body = BlockBody { ommers: uncles.to_vec(), ..Default::default() };
            Ok(BuiltTemplate {
                block: RecoveredBlock::new_unhashed(Block { header, body }, vec![]),
                interrupted: cancelled,
            })
        }

        fn warm_seal_cache(&self, number: u64) {
            self.warmed.lock().unwrap().push(number);
        }

        fn work_published(&self, number: u64) {
            self.published.lock().unwrap().push(number);
        }
    }

    /// Every block indexed; the canonical head is what the test sets, `None` for unknown.
    #[derive(Debug, Clone, Default)]
    struct Indexed(Arc<Mutex<Option<SealedHeader>>>);

    impl ChainIndex for Indexed {
        fn is_indexed(&self, _hash: B256) -> ProviderResult<bool> {
            Ok(true)
        }

        fn canonical_head(&self) -> ProviderResult<Option<SealedHeader>> {
            Ok(self.0.lock().unwrap().clone())
        }
    }

    #[derive(Debug, Clone, Default)]
    struct Counts(Arc<Mutex<LocalCounts>>);

    impl LocalCountsSource for Counts {
        fn counts(&self) -> LocalCounts {
            *self.0.lock().unwrap()
        }
    }

    fn header(number: u64, parent: B256, author: Address) -> SealedHeader {
        SealedHeader::seal_slow(Header {
            number,
            parent_hash: parent,
            beneficiary: author,
            timestamp: 1_700_000_000 + number * 13,
            gas_limit: GAS_LIMIT,
            ..Default::default()
        })
    }

    fn chain(headers: &[&SealedHeader]) -> Arc<Chain> {
        let blocks = headers.iter().map(|h| {
            let block = Block { header: h.header().clone(), body: Default::default() };
            RecoveredBlock::new_sealed(SealedBlock::new_unchecked(block, h.hash()), vec![])
        });
        Arc::new(Chain::new(blocks, ExecutionOutcome::default(), BTreeMap::new()))
    }

    fn commit(head: &SealedHeader) -> CanonStateNotification {
        CanonStateNotification::Commit { new: chain(&[head]) }
    }

    struct Harness {
        source: Arc<FakeSource>,
        registry: WorkRegistry,
        candidates: UncleCandidates,
        phase: watch::Sender<SyncPhase>,
        heads: broadcast::Sender<CanonStateNotification>,
        pool: TestPool,
        counts: Counts,
        chain: Indexed,
        stats: watch::Receiver<ServiceStats>,
        template: watch::Receiver<Option<crate::work::Template>>,
        work: watch::Receiver<Option<crate::work::Work>>,
        stop: Option<tokio::sync::oneshot::Sender<()>>,
        task: JoinHandle<()>,
        genesis: SealedHeader,
    }

    impl Harness {
        fn start(mine: bool, phase: SyncPhase) -> Self {
            Self::start_with(mine, phase, |_| {})
        }

        fn start_with(mine: bool, phase: SyncPhase, setup: impl FnOnce(&FakeSource)) -> Self {
            let source = Arc::new(FakeSource::default());
            setup(&source);
            let registry = WorkRegistry::new(EpochSchedule::new(None));
            let candidates = UncleCandidates::default();
            let (phase_tx, phase_rx) = watch::channel(phase);
            let (driver, _backfill) = link::pair(RequiredBlocks::none());
            let (heads, heads_rx) = broadcast::channel(16);
            let pool = testing_pool();
            let counts = Counts::default();
            let genesis = header(0, B256::ZERO, OTHER);
            let chain = Indexed::default();
            let config = MiningConfig::new(ETHERBASE, Bytes::new(), None, None, None, false);
            let service = MiningService::new(ServiceInputs {
                source: source.clone(),
                registry: registry.clone(),
                gate: Gate::new(phase_rx, driver, chain.clone()),
                candidates: candidates.clone(),
                local: counts.clone(),
                hashrate: HashrateTable::new(),
                config,
                price: MinerGasPrice::default(),
                mine,
                heads: heads_rx,
                new_txs: pool.pending_transactions_listener_for(
                    reth_transaction_pool::TransactionListenerKind::All,
                ),
                head: genesis.clone(),
            });
            let stats = service.stats();
            let (stop, stopped) = tokio::sync::oneshot::channel();
            let task = tokio::spawn(service.run(async {
                let _ = stopped.await;
            }));
            Self {
                source,
                template: registry.subscribe_template(),
                work: registry.subscribe_work(),
                registry,
                candidates,
                phase: phase_tx,
                heads,
                pool,
                counts,
                chain,
                stats,
                stop: Some(stop),
                task,
                genesis,
            }
        }

        fn head(&self, head: &SealedHeader) {
            self.heads.send(commit(head)).unwrap();
        }

        /// Waits for the template slot to hold `extra` on block `number`.
        async fn template_is(&mut self, number: u64, extra: &[u8]) -> crate::work::Template {
            let found = self.template.wait_for(|t| {
                t.as_ref().is_some_and(|b| b.number == number && b.extra_data.as_ref() == extra)
            });
            let found = tokio::time::timeout(WAIT, found).await.expect("no such template");
            found.unwrap().clone().unwrap()
        }

        /// Waits for the work slot to hold block `number`; the block it seals.
        async fn work_is(&mut self, number: u64) -> crate::work::Template {
            let work = self.work.wait_for(|w| w.as_ref().is_some_and(|w| w.number == number));
            let work = *tokio::time::timeout(WAIT, work).await.expect("no such work").unwrap();
            self.registry.get(&work.unwrap().seal_hash).unwrap()
        }

        async fn add_tx(&self) {
            self.pool
                .add_external_transaction(MockTransaction::legacy().with_gas_price(1_000_000_000))
                .await
                .unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_head_publishes_empty_then_full() {
        let mut h = Harness::start_with(true, SyncPhase::Idle, |s| {
            s.hold.store(true, Ordering::SeqCst);
        });
        // The head at start gets the same treatment as a new one. The empty block is work only.
        assert_eq!(h.work_is(1).await.extra_data.as_ref(), b"empty");
        assert!(h.template.borrow().is_none(), "the empty block was published as pending");
        h.source.hold.store(false, Ordering::SeqCst);
        h.template_is(1, b"full").await;

        h.source.hold.store(true, Ordering::SeqCst);
        let b1 = header(1, h.genesis.hash(), OTHER);
        h.head(&b1);
        let empty = h.work_is(2).await;
        assert_eq!(empty.extra_data.as_ref(), b"empty");
        assert_eq!(empty.parent_hash, b1.hash());
        let pending = h.template.borrow().clone().unwrap();
        assert_eq!((pending.number, pending.extra_data.as_ref()), (1, &b"full"[..]));
        let empty_work = h.work.borrow().unwrap().seal_hash;
        h.source.hold.store(false, Ordering::SeqCst);
        h.template_is(2, b"full").await;
        let full_work = h.work.borrow().unwrap().seal_hash;
        assert_ne!(empty_work, full_work);
        // Both remain solvable.
        assert!(h.registry.get(&empty_work).is_some() && h.registry.get(&full_work).is_some());
        let kinds: Vec<_> =
            h.source.calls().iter().filter(|c| c.number == 2).map(|c| c.with_txs).collect();
        assert_eq!(kinds, [false, true]);
        // Both builds of a block are work, so the source hears of each.
        assert_eq!(*h.source.published.lock().unwrap(), [1, 1, 2, 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_head_cancels_the_running_build() {
        let mut h = Harness::start_with(true, SyncPhase::Idle, |s| {
            s.hold.store(true, Ordering::SeqCst);
        });
        h.work_is(1).await;
        // The full build on genesis is held; block 1 arrives.
        let b1 = header(1, h.genesis.hash(), OTHER);
        h.head(&b1);
        h.work_is(2).await;
        h.source.hold.store(false, Ordering::SeqCst);
        h.template_is(2, b"full").await;
        sleep(Duration::from_millis(10)).await;

        let calls = h.source.calls();
        let first_full = calls.iter().find(|c| c.number == 1 && c.with_txs).unwrap();
        assert!(first_full.cancelled, "the build on the old head was not cancelled");
        // Its result was discarded: never published nor registered, the slot stays on b1.
        assert_eq!(h.stats.borrow().templates, 3, "only empty 1, empty 2 and full 2");
        assert_eq!(h.registry.len(), 3);
        assert_eq!(h.template.borrow().as_ref().unwrap().parent_hash, b1.hash());
        assert_eq!(h.work.borrow().unwrap().number, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn recommit_only_with_new_transactions() {
        let mut h = Harness::start(true, SyncPhase::Idle);
        h.template_is(1, b"full").await;
        sleep(Duration::from_secs(5)).await;
        assert_eq!(h.source.calls().len(), 2, "rebuilt without new transactions");

        h.add_tx().await;
        sleep(Duration::from_millis(2100)).await;
        let calls = h.source.calls();
        assert_eq!(calls.len(), 3);
        assert!(calls[2].with_txs);
        sleep(Duration::from_secs(5)).await;
        assert_eq!(h.source.calls().len(), 3, "rebuilt again without new transactions");
    }

    #[tokio::test(start_paused = true)]
    async fn recommit_keeps_the_heads_timestamp() {
        let mut h = Harness::start(true, SyncPhase::Idle);
        let b1 = header(1, h.genesis.hash(), OTHER);
        h.head(&b1);
        let first = h.template_is(2, b"full").await;
        let builds = h.source.calls().len();
        // The paused clock does not move the wall clock: let a second pass for real, so a
        // rebuild that took a fresh head time would get another timestamp.
        std::thread::sleep(Duration::from_millis(1100));
        h.add_tx().await;
        sleep(Duration::from_millis(2100)).await;
        let calls = h.source.calls();
        assert_eq!(calls.len(), builds + 1);
        let rebuilt = h.template.borrow().clone().unwrap();
        assert_eq!(rebuilt.number, 2);
        assert_eq!(rebuilt.timestamp, first.timestamp);
        assert!(calls.iter().filter(|c| c.number == 2).all(|c| c.timestamp == first.timestamp));
    }

    #[tokio::test(start_paused = true)]
    async fn a_side_block_triggers_a_rebuild_with_it_as_uncle() {
        let mut h = Harness::start(true, SyncPhase::Idle);
        let b1 = header(1, h.genesis.hash(), OTHER);
        h.head(&b1);
        h.template_is(2, b"full").await;
        let before = h.source.calls().len();

        // A sibling of the head is a valid uncle for block 2.
        let side = header(1, h.genesis.hash(), ETHERBASE);
        h.candidates.insert_many([side.clone()]);
        let rebuilt = h
            .template
            .wait_for(|t| t.as_ref().unwrap().body().ommers.len() == 1)
            .await
            .unwrap()
            .clone()
            .unwrap();
        assert_eq!(rebuilt.body().ommers[0].hash_slow(), side.hash());
        assert_eq!(h.source.calls().len(), before + 1);

        let second =
            header(1, h.genesis.hash(), address!("0x00000000000000000000000000000000000000f1"));
        h.candidates.insert_many([second]);
        h.template.wait_for(|t| t.as_ref().unwrap().body().ommers.len() == 2).await.unwrap();

        // Two uncles: a third candidate changes nothing.
        let third =
            header(1, h.genesis.hash(), address!("0x00000000000000000000000000000000000000f2"));
        let builds = h.source.calls().len();
        h.candidates.insert_many([third]);
        sleep(Duration::from_millis(100)).await;
        assert_eq!(h.source.calls().len(), builds);
    }

    #[tokio::test(start_paused = true)]
    async fn reorged_out_blocks_become_candidates() {
        let mut h = Harness::start(true, SyncPhase::Idle);
        let a1 = header(1, h.genesis.hash(), ETHERBASE);
        h.head(&a1);
        h.template_is(2, b"full").await;

        let b1 = header(1, h.genesis.hash(), OTHER);
        let b2 = header(2, b1.hash(), OTHER);
        h.heads
            .send(CanonStateNotification::Reorg { old: chain(&[&a1]), new: chain(&[&b1, &b2]) })
            .unwrap();
        let template = h.template_is(3, b"full").await;
        assert_eq!(template.parent_hash, b2.hash());
        assert!(h.candidates.snapshot().iter().any(|c| c.hash() == a1.hash()));
        assert_eq!(
            template.body().ommers.iter().map(Header::hash_slow).collect::<Vec<_>>(),
            [a1.hash()]
        );
    }

    #[test]
    fn adaptive_interval_grows_after_an_interrupted_build_and_shrinks_after_a_complete_one_within_bounds(
    ) {
        let min = Duration::from_secs(2);
        let mut cadence = Cadence::new(min);
        // Half the gas limit filled: toward 2 s / 0.5 + 200 ms, by a tenth.
        cadence.grow(0.5);
        let expected = 0.1f64.mul_add(4.0 + 0.2, 2.0 * 0.9);
        assert!((cadence.interval.as_secs_f64() - expected).abs() < 1e-9);
        // A fill below 10% counts as 10%.
        let mut low = Cadence::new(min);
        low.grow(0.01);
        let mut tenth = Cadence::new(min);
        tenth.grow(0.1);
        assert_eq!(low, tenth);
        // Repeated interruptions stop at 15 s.
        for _ in 0..200 {
            cadence.grow(0.1);
        }
        assert_eq!(cadence.interval, MAX_RECOMMIT);
        // Complete builds bring it back, never below the configured interval.
        let before = cadence.interval;
        cadence.shrink();
        let expected = 0.1f64.mul_add(2.0 - 0.2, 15.0 * 0.9);
        assert!(cadence.interval < before);
        assert!((cadence.interval.as_secs_f64() - expected).abs() < 1e-9);
        for _ in 0..200 {
            cadence.shrink();
        }
        assert_eq!(cadence.interval, min);
    }

    /// Yields until `done` holds; a held build keeps the paused clock from auto-advancing.
    async fn until(mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(Instant::now() < deadline, "condition not reached");
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_interrupted_rebuild_is_kept_and_followed_by_another() {
        let mut h = Harness::start_with(true, SyncPhase::Idle, |s| {
            s.fill_permille.store(100, Ordering::SeqCst);
        });
        h.template_is(1, b"full").await;
        // The next full build runs past the timer, which interrupts it.
        h.source.hold.store(true, Ordering::SeqCst);
        let source = h.source.clone();
        h.add_tx().await;
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(Duration::from_millis(2100)).await;
        until(|| source.started.load(Ordering::SeqCst) == 3).await;
        h.add_tx().await;
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(Duration::from_millis(2100)).await;
        until(|| source.calls().iter().any(|c| c.with_txs && c.cancelled)).await;
        // The interrupted block is published; the follow-up build is held.
        let stats = h.stats.clone();
        until(|| stats.borrow().templates == 3).await;
        assert_eq!(h.template.borrow().as_ref().unwrap().gas_used, GAS_LIMIT / 10);
        until(|| source.started.load(Ordering::SeqCst) == 4).await;
        h.source.hold.store(false, Ordering::SeqCst);
        let builds = h.source.calls().len();
        until(|| source.calls().len() > builds).await;
    }

    #[tokio::test(start_paused = true)]
    async fn no_work_while_the_gate_is_closed() {
        let mut h = Harness::start(true, SyncPhase::Syncing);
        let b1 = header(1, h.genesis.hash(), OTHER);
        h.head(&b1);
        sleep(Duration::from_secs(3)).await;
        assert!(h.work.borrow().is_none());
        assert!(h.template.borrow().is_none());
        assert!(h.source.calls().is_empty());

        // The gate opens on its 1-second check, without a new head.
        h.phase.send_replace(SyncPhase::Idle);
        h.template_is(2, b"full").await;
        assert_eq!(h.work.borrow().unwrap().number, 2);

        h.phase.send_replace(SyncPhase::Syncing);
        sleep(Duration::from_millis(1100)).await;
        assert!(h.work.borrow().is_none());
        assert!(h.template.borrow().is_none());
    }

    /// Waits, short of the 1-second gate check, for both slots to be empty.
    async fn slots_cleared(h: &mut Harness) {
        let cleared = async {
            h.template.wait_for(Option::is_none).await.unwrap();
            h.work.wait_for(Option::is_none).await.unwrap();
        };
        tokio::time::timeout(Duration::from_millis(500), cleared)
            .await
            .expect("the slots kept the old head's work");
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_head_with_the_gate_closed_clears_the_slots_at_once() {
        let mut h = Harness::start(true, SyncPhase::Idle);
        h.template_is(1, b"full").await;
        assert!(h.work.borrow().is_some());

        // The phase turns before the gate check, and a head arrives first.
        h.phase.send_replace(SyncPhase::Syncing);
        h.head(&header(1, h.genesis.hash(), OTHER));
        slots_cleared(&mut h).await;
        sleep(Duration::from_secs(3)).await;
        assert!(h.work.borrow().is_none() && h.template.borrow().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_revert_clears_the_slots_until_the_next_head() {
        let mut h = Harness::start(true, SyncPhase::Idle);
        let b1 = header(1, h.genesis.hash(), OTHER);
        h.head(&b1);
        h.template_is(2, b"full").await;

        h.heads
            .send(CanonStateNotification::Reorg {
                old: chain(&[&b1]),
                new: Arc::new(Chain::default()),
            })
            .unwrap();
        slots_cleared(&mut h).await;
        // The gate checks do not reopen on the reverted block.
        let builds = h.source.calls().len();
        sleep(Duration::from_secs(3)).await;
        assert!(h.work.borrow().is_none() && h.template.borrow().is_none());
        assert_eq!(h.source.calls().len(), builds);

        let a1 = header(1, h.genesis.hash(), ETHERBASE);
        h.head(&a1);
        let template = h.template_is(2, b"full").await;
        assert_eq!(template.parent_hash, a1.hash());
    }

    #[tokio::test(start_paused = true)]
    async fn without_mine_the_template_has_a_zero_coinbase_and_no_work_is_served() {
        let mut h = Harness::start(false, SyncPhase::Idle);
        let b1 = header(1, h.genesis.hash(), OTHER);
        h.head(&b1);
        let template = h.template_is(2, b"full").await;
        assert_eq!(template.beneficiary, Address::ZERO);
        assert!(h.work.borrow().is_none());
        assert!(h.registry.is_empty());
        assert!(h.source.warmed.lock().unwrap().is_empty());
        assert!(h.source.published.lock().unwrap().is_empty());
        // Nothing seals the empty block, so it is not built.
        assert!(h.source.calls().iter().all(|c| c.with_txs));
    }

    #[tokio::test(start_paused = true)]
    async fn a_head_reached_without_a_notification_is_built_on_when_the_gate_opens() {
        let mut h = Harness::start(true, SyncPhase::Syncing);
        // A backfill run moves the chain to block 5 and reports no canonical-state change.
        let mut parent = h.genesis.clone();
        for number in 1..=5 {
            parent = header(number, parent.hash(), OTHER);
        }
        *h.chain.0.lock().unwrap() = Some(parent.clone());
        sleep(Duration::from_millis(1100)).await;
        assert!(h.source.calls().is_empty());

        h.phase.send_replace(SyncPhase::Latched);
        let template = h.template_is(6, b"full").await;
        assert_eq!(template.parent_hash, parent.hash());
        assert!(h.source.calls().iter().all(|c| c.number == 6), "built on a stale head");
    }

    #[tokio::test(start_paused = true)]
    async fn an_uncle_check_that_builds_nothing_keeps_the_new_transactions() {
        let mut h = Harness::start(true, SyncPhase::Idle);
        h.template_is(1, b"full").await;
        let builds = h.source.calls().len();
        h.add_tx().await;
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        // Not an uncle of block 1: the check selects the same (no) uncles and builds nothing.
        h.candidates.insert_many([header(1, B256::repeat_byte(9), ETHERBASE)]);
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(h.source.calls().len(), builds);
        // The recommit timer still takes the transaction.
        sleep(Duration::from_millis(2100)).await;
        let calls = h.source.calls();
        assert_eq!(calls.len(), builds + 1, "the new transaction was dropped");
        assert!(calls[builds].with_txs);
    }

    #[tokio::test(start_paused = true)]
    async fn a_panicking_build_does_not_stall_rebuilds() {
        let mut h = Harness::start_with(true, SyncPhase::Idle, |s| {
            s.panics.store(1, Ordering::SeqCst);
        });
        h.work_is(1).await;
        h.add_tx().await;
        // Without a result for the panicked build, the service would wait on it forever.
        h.template_is(1, b"full").await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_build_on_a_new_head_clears_the_old_work_and_recommit_retries_it() {
        let mut h = Harness::start(true, SyncPhase::Idle);
        h.template_is(1, b"full").await;
        assert_eq!(h.work_is(1).await.number, 1);

        // Every build on block 1 fails: the work on genesis must not be served for it.
        h.source.failing.store(true, Ordering::SeqCst);
        let b1 = header(1, h.genesis.hash(), OTHER);
        h.head(&b1);
        tokio::time::timeout(WAIT, h.work.wait_for(Option::is_none))
            .await
            .expect("the previous head's work is still served")
            .unwrap();
        assert!(h.template.borrow().is_none(), "the previous head's template is still published");
        // Retries on the recommit timer fail too, and the slots stay empty.
        sleep(Duration::from_secs(5)).await;
        assert!(h.work.borrow().is_none() && h.template.borrow().is_none());

        // No transaction arrived: the next tick builds again, empty first, and publishes.
        // Full builds are held so the empty work is not replaced before the test sees it.
        h.source.hold.store(true, Ordering::SeqCst);
        h.source.failing.store(false, Ordering::SeqCst);
        assert_eq!(h.work_is(2).await.extra_data.as_ref(), b"empty");
        h.source.hold.store(false, Ordering::SeqCst);
        h.template_is(2, b"full").await;
        assert!(h.source.calls().iter().all(|c| c.number != 2 || !c.cancelled));
    }

    #[tokio::test(start_paused = true)]
    async fn mined_head_and_side_counts_follow_the_driver_stats() {
        let mut h = Harness::start(true, SyncPhase::Idle);
        h.template_is(1, b"full").await;
        assert_eq!(h.source.warmed.lock().unwrap().first(), Some(&1));
        *h.counts.0.lock().unwrap() =
            LocalCounts { head: 2, side: 1, failed: 1, ..Default::default() };
        let stats = h.stats.wait_for(|s| s.local.head == 2).await.unwrap();
        assert_eq!(stats.local.side, 1);
        assert_eq!(stats.local.failed, 1);
        assert!(stats.templates >= 2);
    }

    #[tokio::test(start_paused = true)]
    async fn the_service_stops_on_shutdown() {
        let mut h = Harness::start(true, SyncPhase::Idle);
        h.template_is(1, b"full").await;
        h.stop.take().unwrap().send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), &mut h.task)
            .await
            .expect("the service did not stop")
            .unwrap();

        // It also stops when the notifications end.
        let h = Harness::start(true, SyncPhase::Idle);
        let Harness { heads, task, stop, .. } = h;
        drop(heads);
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the service did not stop")
            .unwrap();
        drop(stop);
    }

    /// The node's source on a database: the real builder and the real uncle rules.
    mod node {
        use super::*;
        use alloy_consensus::{SignableTransaction, TxLegacy};
        use alloy_genesis::{Genesis, GenesisAccount};
        use alloy_network::TxSignerSync;
        use alloy_primitives::TxKind;
        use etc_chainspec::{EtcForkBlocks, EtcParams};
        use etc_consensus::{AncestorLookup, SealCheckPolicy};
        use etc_evm::EtcEvmConfig;
        use reth_e2e_test_utils::wallet::test_signer;
        use reth_evm::{database::StateProviderDatabase, execute::Executor, ConfigureEvm};
        use reth_primitives_traits::Recovered;
        use reth_provider::{
            providers::BlockchainProvider,
            test_utils::{create_test_provider_factory_with_chain_spec, MockNodeTypesWithDB},
            BlockWriter, HashedPostStateProvider, HeaderProvider, ProviderFactory,
            StateRootProvider, TrieWriter,
        };
        use reth_storage_api::EvmStateProviderAdapter;
        use reth_transaction_pool::{
            blobstore::InMemoryBlobStore, noop::MockTransactionValidator, CoinbaseTipOrdering,
            EthPooledTransaction, LocalTransactionConfig, Pool, PoolConfig, TransactionOrigin,
        };
        use std::collections::HashMap;

        const CHAIN_ID: u64 = 61_000;
        const UNCLE: Address = address!("0x00000000000000000000000000000000000000a1");

        type NodePool = Pool<
            MockTransactionValidator<EthPooledTransaction>,
            CoinbaseTipOrdering<EthPooledTransaction>,
            InMemoryBlobStore,
        >;
        type Factory = ProviderFactory<MockNodeTypesWithDB>;

        /// Every fork at genesis, the minimum difficulty, the first test signer funded.
        fn chain_spec() -> Arc<EtcChainSpec> {
            let funded = GenesisAccount::default().with_balance(U256::from(10u128.pow(21)));
            let mut genesis = Genesis::default()
                .with_difficulty(U256::from(131_072))
                .with_gas_limit(8_000_000)
                .with_timestamp(1_700_000_000)
                .extend_accounts([(test_signer(0).address(), funded)]);
            genesis.config.chain_id = CHAIN_ID;
            let blocks = EtcForkBlocks {
                homestead: Some(0),
                gas_reprice: Some(0),
                die_hard: Some(0),
                gotham: Some(0),
                defuse: Some(0),
                atlantis: Some(0),
                agharta: Some(0),
                phoenix: Some(0),
                thanos: Some(0),
                magneto: Some(0),
                mystique: Some(0),
                spiral: Some(0),
                wasp: None,
            };
            let params = EtcParams {
                network_id: CHAIN_ID + 1,
                ecip1017_era_rounds: 5_000_000,
                ..Default::default()
            };
            Arc::new(EtcChainSpec::new(
                alloy_chains::Chain::from_id(CHAIN_ID),
                genesis,
                blocks,
                params,
            ))
        }

        fn templates(
            factory: &Factory,
            pool: &NodePool,
            evm_config: &EtcEvmConfig,
            consensus: &Arc<EtcConsensus<EtcChainSpec>>,
        ) -> NodeTemplates<BlockchainProvider<MockNodeTypesWithDB>, NodePool> {
            let builder = TemplateBuilder::new(
                BlockchainProvider::new(factory.clone()).unwrap(),
                pool.clone(),
                evm_config.clone(),
                consensus.clone(),
                LocalTransactionConfig::default(),
            );
            NodeTemplates::new(builder, consensus.clone())
        }

        /// A block on `parent` without transactions, for `etherbase`.
        fn block_on(
            source: &impl TemplateSource,
            parent: &SealedHeader,
            etherbase: Address,
        ) -> RecoveredBlock<Block> {
            let config = MiningConfig::new(etherbase, Bytes::new(), None, None, None, false);
            let parent = TemplateParent::new(parent.clone(), parent.timestamp + 13);
            let price = MinerGasPrice::default();
            source.build(&parent, &[], &config, &price, false, &Interrupt::default()).unwrap().block
        }

        /// Executes `block` on the latest state and writes it.
        fn persist(factory: &Factory, evm_config: &EtcEvmConfig, block: &RecoveredBlock<Block>) {
            let state = factory.latest().unwrap();
            let adapter = EvmStateProviderAdapter(&*state);
            let output =
                evm_config.executor(StateProviderDatabase::new(&adapter)).execute(block).unwrap();
            let hashed = state.hashed_post_state(&output.state).unwrap();
            let (root, trie_updates) = state.state_root_with_updates(hashed.clone()).unwrap();
            assert_eq!(root, block.state_root);
            drop(state);
            let outcome = ExecutionOutcome::new(
                output.state,
                vec![output.result.receipts],
                block.number,
                vec![],
            );
            let provider = factory.provider_rw().unwrap();
            provider
                .append_blocks_with_state(vec![block.clone()], &outcome, hashed.into_sorted())
                .unwrap();
            provider.write_trie_updates(trie_updates).unwrap();
            provider.commit().unwrap();
        }

        fn transfer(nonce: u64) -> Recovered<TransactionSigned> {
            let signer = test_signer(0);
            let mut tx = TxLegacy {
                chain_id: Some(CHAIN_ID),
                nonce,
                gas_price: 1_000_000_000,
                gas_limit: 21_000,
                to: TxKind::Call(OTHER),
                value: U256::from(1),
                input: Bytes::new(),
            };
            let signature = signer.sign_transaction_sync(&mut tx).unwrap();
            Recovered::new_unchecked(
                TransactionSigned::Legacy(tx.into_signed(signature)),
                signer.address(),
            )
        }

        #[tokio::test(start_paused = true)]
        async fn node_templates_build_empty_then_full_and_take_only_a_valid_side_block() {
            let spec = chain_spec();
            let factory =
                create_test_provider_factory_with_chain_spec(Arc::new(spec.inner.clone()));
            reth_db_common::init::init_genesis(&factory).unwrap();
            let genesis = factory.sealed_header(0).unwrap().unwrap();
            let policy = SealCheckPolicy::Sampled { interval: u64::MAX, full_from: u64::MAX };
            let consensus = Arc::new(EtcConsensus::new(spec.clone()).with_seal_policy(policy));
            let evm_config = EtcEvmConfig::new(spec);
            let pool: NodePool = Pool::new(
                MockTransactionValidator::default(),
                CoinbaseTipOrdering::default(),
                InMemoryBlobStore::default(),
                PoolConfig { minimal_protocol_basefee: 1, ..Default::default() },
            );

            // Block 1 is the head; a sibling of it is a valid uncle of block 2, the same sibling
            // with a wrong difficulty is not, and it is tried first as the etherbase's.
            let at_genesis = templates(&factory, &pool, &evm_config, &consensus);
            let b1 = block_on(&at_genesis, &genesis, OTHER);
            let sibling = block_on(&at_genesis, &genesis, UNCLE).clone_sealed_header();
            let bad = SealedHeader::seal_slow(Header {
                beneficiary: ETHERBASE,
                difficulty: sibling.difficulty + U256::from(1),
                ..sibling.header().clone()
            });
            persist(&factory, &evm_config, &b1);
            let b1 = b1.clone_sealed_header();
            let known: HashMap<B256, (SealedHeader, Vec<Header>)> =
                [(genesis.hash(), (genesis.clone(), vec![])), (b1.hash(), (b1.clone(), vec![]))]
                    .into_iter()
                    .collect();
            consensus
                .set_ancestor_lookup(AncestorLookup::new(move |hash| known.get(&hash).cloned()));
            let tx = transfer(0);
            let len = alloy_eips::eip2718::Encodable2718::encode_2718_len(tx.inner());
            pool.add_transaction(TransactionOrigin::External, EthPooledTransaction::new(tx, len))
                .await
                .unwrap();

            let registry = WorkRegistry::new(EpochSchedule::new(None));
            let candidates = UncleCandidates::default();
            let (_phase, phase_rx) = watch::channel(SyncPhase::Idle);
            let (driver, _backfill) = link::pair(RequiredBlocks::none());
            let (_heads, heads_rx) = broadcast::channel(16);
            let config = MiningConfig::new(ETHERBASE, Bytes::new(), None, None, None, false);
            let mut template = registry.subscribe_template();
            let service = MiningService::new(ServiceInputs {
                source: templates(&factory, &pool, &evm_config, &consensus),
                registry: registry.clone(),
                gate: Gate::new(phase_rx, driver, Indexed::default()),
                candidates: candidates.clone(),
                local: Counts::default(),
                hashrate: HashrateTable::new(),
                config,
                price: MinerGasPrice::default(),
                mine: true,
                heads: heads_rx,
                new_txs: pool.pending_transactions_listener_for(
                    reth_transaction_pool::TransactionListenerKind::All,
                ),
                head: b1.clone(),
            });
            let task = tokio::spawn(service.run(std::future::pending()));

            // The empty block is work only: the first template carries the pool's transaction.
            template.changed().await.unwrap();
            let full = template.borrow_and_update().clone().unwrap();
            assert_eq!((full.number, full.parent_hash), (2, b1.hash()));
            assert_eq!(full.body().transactions.len(), 1);
            assert!(full.body().ommers.is_empty());
            assert_eq!(registry.len(), 2);

            candidates.insert_many([bad, sibling.clone()]);
            let with_uncle = template
                .wait_for(|t| t.as_ref().is_some_and(|b| !b.body().ommers.is_empty()))
                .await
                .unwrap()
                .clone()
                .unwrap();
            assert_eq!(with_uncle.body().ommers, [sibling.header().clone()]);
            assert_eq!(with_uncle.body().transactions.len(), 1);
            task.abort();
        }
    }
}

//! What the node prints about its sync: a progress line every [`REPORT_INTERVAL`] while it
//! catches up, one line per imported head (or per [`IMPORTED_WINDOW`] in bursts) at the tip, a
//! peers line every [`PEERS_EVERY`] reports, and one line for a reorg.
//!
//! A task like Reth's `handle_events` reads the node's event streams and a clock; it never blocks
//! the driver, which only publishes a small [`SyncView`] on a `watch` channel ([`SyncViewTx`]).
//! What a line says is decided by pure functions and small state machines ([`phase`],
//! [`Progress`], [`Imported`], [`Meter`], `fmt_*`); [`spawn`] is the glue.

use crate::driver::SyncProvider;
use alloy_consensus::BlockHeader;
use alloy_primitives::{B256, U256};
use futures::{Stream, StreamExt};
use reth_engine_primitives::ConsensusEngineEvent;
use reth_ethereum_primitives::EthPrimitives;
use reth_network_api::{Peers, PeersInfo};
use reth_primitives_traits::{BlockBody, SealedHeader};
use reth_provider::{
    BlockNumReader, CanonStateNotification, CanonStateNotifications, ProviderResult,
    StageCheckpointReader,
};
use reth_stages_types::StageId;
use reth_tasks::TaskExecutor;
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::{broadcast::error::RecvError, watch},
    time::{interval_at, sleep_until, timeout, MissedTickBehavior},
};
use tracing::{debug, info};

/// How often the progress line is considered: 10 seconds at the info level, one second at
/// debug.
pub const REPORT_INTERVAL: Duration = Duration::from_secs(10);

/// The peers line is written every this many reports: 15 reports, 150 seconds.
pub const PEERS_EVERY: u64 = 15;

/// A progress line whose numbers did not change is written only every this many reports
/// (a minute): a sync that is waiting should be visibly alive.
pub const UNCHANGED_EVERY: u64 = 6;

/// Blocks imported within this window are written as one line: at most one line a second.
pub const IMPORTED_WINDOW: Duration = Duration::from_secs(1);

/// The stages of the node's pipeline, in the order they run (`StageId::ALL` less `Era` and
/// `PruneSenderRecovery`, which the node's pipeline does not hold).
pub const PIPELINE: [StageId; 13] = [
    StageId::Headers,
    StageId::Bodies,
    StageId::SenderRecovery,
    StageId::Execution,
    StageId::MerkleUnwind,
    StageId::AccountHashing,
    StageId::StorageHashing,
    StageId::MerkleExecute,
    StageId::TransactionLookup,
    StageId::IndexStorageHistory,
    StageId::IndexAccountHistory,
    StageId::Prune,
    StageId::Finish,
];

// ---- what the driver publishes ------------------------------------------------------------------

/// What the driver knows and the reporter prints. In memory, written by the driver at every tick
/// and by its resolution task while it walks; read with [`watch::Receiver::borrow`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncView {
    /// Peers whose head is known.
    pub peers_known: usize,
    /// Of them, the peers that can be a sync source now: not on cooldown and owing no required
    /// block.
    pub peers_usable: usize,
    /// The best claim of the peers (the highest total difficulty).
    pub best: Option<BestPeer>,
    /// The number and hash of the head a resolution fetched last, a peer's claim.
    pub claim: Option<(B256, u64)>,
    /// The sync target, while there is one.
    pub target: Option<TargetView>,
    /// The resolution of a claim, while one runs: the walk of its headers and their seals.
    pub walk: Option<WalkView>,
}

/// The best claim of the peers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BestPeer {
    /// The claimed head's hash.
    pub hash: B256,
    /// The claimed total difficulty.
    pub td: U256,
    /// The claimed head's number, when the peer announced a block (a `Status` carries none).
    pub number: Option<u64>,
}

/// The head the driver is catching up to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TargetView {
    /// The block the forkchoice update names (the tip of the chunk, for a far head).
    pub head: u64,
    /// The local head when the target was set: where the chunk starts.
    pub from: u64,
    /// Whether a chunk of verified headers goes with it, for the engine's backfill.
    pub chunk: bool,
}

/// The progress of a resolution: the headers walked down from the claim, then their seals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalkView {
    /// What the resolution is doing.
    pub stage: WalkStage,
    /// Headers (or seals) done.
    pub done: u64,
    /// Headers (or seals) in all.
    pub of: u64,
}

/// What a resolution is doing, see [`WalkView`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalkStage {
    /// Downloading the chunk's headers from the claimant.
    Headers,
    /// Verifying their seals.
    Seals,
}

impl SyncView {
    /// The highest block number a peer is known to be at: its announced head, the claim a
    /// resolution fetched when it is the best peer's, or the sync target.
    pub fn best_known(&self) -> Option<u64> {
        let announced = self.best.and_then(|best| best.number);
        let claimed = self
            .claim
            .filter(|(hash, _)| self.best.is_some_and(|best| best.hash == *hash))
            .map(|(_, number)| number);
        [announced, claimed, self.target.map(|target| target.head)].into_iter().flatten().max()
    }
}

/// The driver's end of the view: a `watch` sender behind an `Arc`, so that the driver and its
/// resolution tasks each write their own fields. `send_modify` takes the channel's lock for the
/// closure alone, never across an `.await`.
#[derive(Debug, Clone)]
pub struct SyncViewTx(Arc<watch::Sender<SyncView>>);

impl Default for SyncViewTx {
    fn default() -> Self {
        Self(Arc::new(watch::channel(SyncView::default()).0))
    }
}

impl SyncViewTx {
    /// Changes the view in place.
    pub fn update(&self, change: impl FnOnce(&mut SyncView)) {
        self.0.send_modify(change);
    }

    /// A copy of the view as it is now.
    pub fn get(&self) -> SyncView {
        self.0.borrow().clone()
    }

    /// The reporter's end.
    pub fn subscribe(&self) -> watch::Receiver<SyncView> {
        self.0.subscribe()
    }
}

// ---- what the reporter reads --------------------------------------------------------------------

/// The checkpoints the reporter reads from the database, point reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Facts {
    /// The best block of the provider.
    pub best: u64,
    /// The checkpoint of each stage of [`PIPELINE`], in that order (zero without one).
    pub stages: [u64; 13],
    /// The gas the execution stage has processed and the gas it has to process
    /// (`ExecutionCheckpoint`, "progress measured in gas"), when it has a checkpoint.
    pub gas: Option<(u64, u64)>,
}

impl Facts {
    /// Where the headers written so far end: the target of the pipeline run in progress.
    pub const fn headers(&self) -> u64 {
        self.stages[0]
    }

    /// Where the pipeline run in progress began (and the head the node has finished).
    pub const fn finish(&self) -> u64 {
        self.stages[12]
    }

    /// Whether the pipeline has headers it has not finished.
    pub const fn running(&self) -> bool {
        self.headers() > self.finish()
    }

    /// The local head: the last block every stage finished while the pipeline runs, the best block
    /// otherwise.
    pub const fn head(&self) -> u64 {
        if self.running() { self.finish() } else { self.best }
    }
}

/// Reads [`Facts`]: the best block and one checkpoint per stage. Point reads, for the blocking
/// pool.
pub fn read_facts<P>(provider: &P) -> ProviderResult<Facts>
where
    P: BlockNumReader + StageCheckpointReader,
{
    let mut facts = Facts { best: provider.best_block_number()?, ..Facts::default() };
    for (slot, stage) in facts.stages.iter_mut().zip(PIPELINE) {
        let checkpoint = provider.get_stage_checkpoint(stage)?;
        *slot = checkpoint.map_or(0, |checkpoint| checkpoint.block_number);
        if stage == StageId::Execution {
            facts.gas = checkpoint
                .and_then(|checkpoint| checkpoint.entities())
                .map(|entities| (entities.processed, entities.total));
        }
    }
    Ok(facts)
}

// ---- what is being done -------------------------------------------------------------------------

/// What the node is doing, for the progress line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// No peer is connected.
    Waiting,
    /// Nothing to catch up with.
    Idle,
    /// A claim is being resolved: its headers downloaded, its seals verified.
    Walk(WalkView),
    /// The pipeline runs a chunk: `stage` is the first that has not reached `to`; `done` of `of`
    /// blocks of the chunk are behind it.
    Pipeline {
        /// The stage in progress.
        stage: StageId,
        /// The stage's checkpoint less the chunk's start.
        done: u64,
        /// The chunk's length.
        of: u64,
    },
    /// A chunk was handed over and the engine's backfill has not started it.
    Handed {
        /// The chunk's tip.
        to: u64,
    },
    /// The engine downloads and executes a head near the local head.
    Live {
        /// The sync target.
        target: u64,
    },
}

/// What the node is doing, from what the driver publishes, what the database says and how many
/// peers are connected.
pub fn phase(view: &SyncView, facts: &Facts, connected: usize) -> Phase {
    if connected == 0 {
        return Phase::Waiting;
    }
    if facts.running() {
        let (from, to) = (facts.finish(), facts.headers());
        // `PIPELINE[0]`, the headers, is written by the backfill, not run as a stage.
        let stage = PIPELINE
            .iter()
            .zip(facts.stages)
            .skip(1)
            .find(|(_, checkpoint)| *checkpoint < to)
            .map_or(StageId::Finish, |(stage, _)| *stage);
        let at = PIPELINE.iter().position(|id| *id == stage).map_or(from, |i| facts.stages[i]);
        return Phase::Pipeline {
            stage,
            done: at.saturating_sub(from).min(to - from),
            of: to - from,
        };
    }
    if let Some(walk) = view.walk {
        return Phase::Walk(walk);
    }
    // The driver publishes once a tick: a target the head has reached is over.
    match view.target.filter(|target| target.head > facts.head()) {
        Some(target) if target.chunk => Phase::Handed { to: target.head },
        Some(target) => Phase::Live { target: target.head },
        None => Phase::Idle,
    }
}

// ---- rates, percentages, times ------------------------------------------------------------------

/// The speed of something that counts up, now and since it began.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Meter {
    first: Option<(f64, u64)>,
    last: Option<(f64, u64)>,
}

/// What a [`Meter`] measured.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Speed {
    /// Per second since the previous sample; `None` for the first sample.
    pub now: Option<f64>,
    /// Per second since the first sample; `None` for the first sample.
    pub avg: Option<f64>,
}

impl Meter {
    /// Takes the sample `value` at `secs` seconds on any clock that only goes up. A value below
    /// the last one (a counter that restarted) counts as no progress, not a negative speed.
    pub fn sample(&mut self, secs: f64, value: u64) -> Speed {
        let rate = |(from_secs, from): (f64, u64)| {
            let elapsed = secs - from_secs;
            (elapsed > 0.0).then(|| value.saturating_sub(from) as f64 / elapsed)
        };
        let speed = Speed {
            now: self.last.and_then(rate),
            avg: self.first.and_then(rate),
        };
        self.first.get_or_insert((secs, value));
        self.last = Some((secs, value));
        speed
    }
}

/// `done` of `of` as a percentage, never above 100, rounded down to two places so that 99.999% is
/// not shown as 100%: Reth's `EntitiesCheckpoint::fmt_percentage`. A total of zero is complete.
pub fn percent(done: u64, of: u64) -> f64 {
    if of == 0 {
        return 100.0;
    }
    let value = (100.0 * done as f64 / of as f64).clamp(0.0, 100.0);
    (value * 100.0).floor() / 100.0
}

/// The time left for `remaining` at `per_second`; `None` when the speed is not known or is zero.
pub fn eta(remaining: u64, per_second: Option<f64>) -> Option<Duration> {
    let per_second = per_second.filter(|rate| *rate > 0.0)?;
    Duration::try_from_secs_f64(remaining as f64 / per_second).ok()
}

/// `1234567` as `1,234,567`.
pub fn fmt_int(value: u64) -> String {
    group(&value.to_string())
}

/// Digits grouped by three, from the right.
pub fn group(digits: &str) -> String {
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

/// A speed: `-` when unknown, one decimal below 100, none from there on.
pub fn fmt_rate(rate: Option<f64>) -> String {
    match rate {
        None => "-".to_owned(),
        Some(rate) if rate < 100.0 => format!("{rate:.1}"),
        Some(rate) => fmt_int(rate.round() as u64),
    }
}

/// A time left, in its two largest units: `2d 03h`, `3h 05m`, `4m 12s`, `37s`.
pub fn fmt_eta(time: Duration) -> String {
    let secs = time.as_secs();
    let (days, hours, minutes, seconds) =
        (secs / 86_400, secs % 86_400 / 3_600, secs % 3_600 / 60, secs % 60);
    match (days, hours, minutes) {
        (0, 0, 0) => format!("{seconds}s"),
        (0, 0, _) => format!("{minutes}m {seconds:02}s"),
        (0, _, _) => format!("{hours}h {minutes:02}m"),
        _ => format!("{days}d {hours:02}h"),
    }
}

/// A hash as `0xd0a4..8dfe`: the first two and the last two bytes.
pub fn short_hash(hash: B256) -> String {
    let bytes = hash.as_slice();
    let hex = alloy_primitives::hex::encode;
    format!("0x{}..{}", hex(&bytes[..2]), hex(&bytes[30..]))
}

// ---- the progress line --------------------------------------------------------------------------

/// What a progress line is a line of: when it changes, the meter of the phase starts again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Key {
    Walk(WalkStage, u64),
    Stage(StageId, u64),
    Handed,
    Live,
}

/// The state of the progress line: the meters, the clock of the catch-up and what was last
/// written. One [`Progress::line`] call per report.
#[derive(Debug, Default)]
pub struct Progress {
    key: Option<Key>,
    unit: Meter,
    gas: Meter,
    /// The seconds and the head when the catch-up began: the chain's average speed and the ETA.
    began: Option<(f64, u64)>,
    last: Option<(Phase, u64)>,
    quiet: u64,
}

impl Progress {
    /// The progress line for the report at `secs` (seconds since the node started), or `None` when
    /// there is nothing to say: no catch-up, or the same numbers as the last report (said again
    /// every [`UNCHANGED_EVERY`] reports).
    pub fn line(
        &mut self,
        secs: f64,
        phase: Phase,
        facts: &Facts,
        view: &SyncView,
        connected: usize,
    ) -> Option<String> {
        let head = facts.head();
        let (key, label, done, of, unit) = match &phase {
            Phase::Waiting => {
                self.forget();
                return Some(format!("Waiting for peers... {}s", secs.round() as u64));
            }
            Phase::Idle => {
                self.forget();
                return None;
            }
            Phase::Walk(walk) => {
                let (label, unit) = match walk.stage {
                    WalkStage::Headers => ("Headers", "headers"),
                    WalkStage::Seals => ("Seals", "seals"),
                };
                (Key::Walk(walk.stage, walk.of), label, walk.done, walk.of, unit)
            }
            Phase::Pipeline { stage, done, of } => {
                (Key::Stage(*stage, facts.headers()), stage.as_str(), *done, *of, "blocks")
            }
            Phase::Handed { to } => {
                (Key::Handed, "Handover", 0, to.saturating_sub(head), "blocks")
            }
            Phase::Live { target } => (Key::Live, "Live", head, *target, "blocks"),
        };
        if self.key != Some(key) {
            self.key = Some(key);
            self.unit = Meter::default();
            self.gas = Meter::default();
        }
        let speed = self.unit.sample(secs, done);
        let (began_secs, began_head) = *self.began.get_or_insert((secs, head));
        let chain_avg = (secs > began_secs && head > began_head)
            .then(|| (head - began_head) as f64 / (secs - began_secs));

        let unchanged = self.last == Some((phase, head));
        self.last = Some((phase, head));
        if unchanged {
            self.quiet += 1;
            if !self.quiet.is_multiple_of(UNCHANGED_EVERY) {
                return None;
            }
        } else {
            self.quiet = 0;
        }

        let mut line = format!(
            "Syncing {label:<19}| {:>10} / {:>10} ({:>6.2}%) | now {} {unit}/s",
            fmt_int(done),
            fmt_int(of),
            percent(done, of),
            fmt_rate(speed.now),
        );
        if phase_is_execution(phase)
            && let Some((processed, _)) = facts.gas
        {
            let gas = self.gas.sample(secs, processed / 1_000_000);
            line.push_str(&format!(", {} MGas/s", fmt_rate(gas.now)));
        }
        line.push_str(&format!(" | head #{}", fmt_int(head)));
        if let Some(best) = view.best_known().filter(|best| *best >= head) {
            line.push_str(&format!(
                " of #{} ({:.2}%)",
                fmt_int(best),
                percent(head, best)
            ));
            line.push_str(&format!(" | avg {} blocks/s", fmt_rate(chain_avg)));
            if let Some(left) = eta(best - head, chain_avg) {
                line.push_str(&format!(" | ETA {}", fmt_eta(left)));
            }
        }
        line.push_str(&format!(" | peers {connected} ({} usable)", view.peers_usable));
        let _ = view.peers_known;
        Some(line)
    }

    /// The catch-up is over (or has not begun): the next one measures from its own start.
    fn forget(&mut self) {
        *self = Self::default();
    }
}

const fn phase_is_execution(phase: Phase) -> bool {
    matches!(phase, Phase::Pipeline { stage: StageId::Execution, .. })
}

// ---- the peers line -----------------------------------------------------------------------------

/// The name of a client from its `client_version` (`name/v1.12.20-stable/linux-amd64/go1.21`):
/// what is before the first slash.
pub fn client_name(version: &str) -> &str {
    version.split('/').next().filter(|name| !name.is_empty()).unwrap_or("unknown")
}

/// `Peers: 13 | usable as sync source: 12 | alpha (54%), beta (31%), gamma (15%)`: the peers
/// line, the clients grouped by name, the most numerous first.
pub fn peers_line(connected: usize, usable: usize, versions: &[Arc<str>]) -> String {
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for version in versions {
        *counts.entry(client_name(version)).or_default() += 1;
    }
    let mut clients: Vec<_> = counts.into_iter().collect();
    clients.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
    let total = versions.len().max(1) as f64;
    let mix: Vec<String> = clients
        .iter()
        .map(|(name, count)| format!("{name} ({:.0}%)", *count as f64 * 100.0 / total))
        .collect();
    let mut line = format!("Peers: {connected} | usable as sync source: {usable}");
    if !mix.is_empty() {
        line.push_str(" | ");
        line.push_str(&mix.join(", "));
    }
    line
}

// ---- the imported blocks ------------------------------------------------------------------------

/// The blocks the engine made canonical since the last line, written at most once an
/// [`IMPORTED_WINDOW`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Imported {
    /// The first and the last block.
    pub range: Option<(u64, u64)>,
    /// The last block's hash.
    pub hash: B256,
    /// Blocks.
    pub blocks: u64,
    /// Transactions.
    pub txs: u64,
    /// Gas used.
    pub gas: u64,
    /// Time the engine took to execute and validate them.
    pub took: Duration,
}

impl Imported {
    /// Adds a block.
    pub fn push(&mut self, number: u64, hash: B256, txs: usize, gas: u64, took: Duration) {
        let first = self.range.map_or(number, |(first, _)| first);
        self.range = Some((first, number));
        self.hash = hash;
        self.blocks += 1;
        self.txs += txs as u64;
        self.gas += gas;
        self.took += took;
    }

    /// Whether nothing was added.
    pub const fn is_empty(&self) -> bool {
        self.blocks == 0
    }

    /// The line:
    /// `Imported #17,330,101 (0xabcd..ef12) | 3 txs | 0.21 MGas | 12.4 ms | 17 MGas/s | peers 13`,
    /// with the range and the block count when there are several.
    pub fn line(&self, peers: usize) -> String {
        let (first, last) = self.range.unwrap_or_default();
        let blocks = if self.blocks > 1 {
            format!(
                "#{}..#{} ({} blocks, head {})",
                fmt_int(first),
                fmt_int(last),
                self.blocks,
                short_hash(self.hash)
            )
        } else {
            format!("#{} ({})", fmt_int(last), short_hash(self.hash))
        };
        let mgas = self.gas as f64 / 1_000_000.0;
        let rate = (!self.took.is_zero()).then(|| mgas / self.took.as_secs_f64());
        format!(
            "Imported {blocks} | {} txs | {mgas:.2} MGas | {:.1} ms | {} MGas/s | peers {peers}",
            fmt_int(self.txs),
            self.took.as_secs_f64() * 1000.0,
            fmt_rate(rate),
        )
    }
}

/// The line for a reorg: the canonical blocks `old` (first, last) replaced by `new`.
pub fn reorg_line(old: (u64, u64), new: (u64, u64), head: B256) -> String {
    let count = |(first, last): (u64, u64)| last.saturating_sub(first) + 1;
    format!(
        "Reorg: {} blocks #{}..#{} replaced by {} blocks #{}..#{} | new head #{} ({})",
        count(old),
        fmt_int(old.0),
        fmt_int(old.1),
        count(new),
        fmt_int(new.0),
        fmt_int(new.1),
        fmt_int(new.1),
        short_hash(head),
    )
}

/// The line for the head the node starts from.
pub fn head_line(number: u64, hash: B256, td: Option<U256>) -> String {
    let td = td.map_or_else(|| "not indexed yet".to_owned(), |td| group(&td.to_string()));
    format!("Chain head #{} ({}) | total difficulty {td}", fmt_int(number), short_hash(hash))
}

// ---- the task -----------------------------------------------------------------------------------

/// What the reporter needs from the node.
#[derive(Debug)]
pub struct Reporter<P, N> {
    /// The provider: the checkpoints and the head.
    pub provider: P,
    /// The network: peers.
    pub network: N,
    /// The driver's view.
    pub view: watch::Receiver<SyncView>,
}

/// Starts the reporter on `executor`, as a task of its own: not critical, the executor stops it at
/// shutdown. `events` is the engine's event stream and `canonical` the canonical state's.
pub fn spawn<P, N, S>(
    executor: &TaskExecutor,
    reporter: Reporter<P, N>,
    events: S,
    canonical: CanonStateNotifications<EthPrimitives>,
) where
    P: SyncProvider,
    N: Peers + PeersInfo + Clone + 'static,
    S: Stream<Item = ConsensusEngineEvent<EthPrimitives>> + Unpin + Send + 'static,
{
    let blocking = executor.clone();
    executor.spawn_task(run(blocking, reporter, events, canonical));
}

async fn run<P, N, S>(
    executor: TaskExecutor,
    reporter: Reporter<P, N>,
    mut events: S,
    mut canonical: CanonStateNotifications<EthPrimitives>,
) where
    P: SyncProvider,
    N: Peers + PeersInfo + Clone + 'static,
    S: Stream<Item = ConsensusEngineEvent<EthPrimitives>> + Unpin + Send + 'static,
{
    let Reporter { provider, network, view } = reporter;
    let began = Instant::now();

    // The head the node starts from, once.
    let reader = provider.clone();
    let start = executor
        .spawn_blocking(move || {
            let head = reader.best_block_number()?;
            let header = reader.sealed_header(head)?;
            let td = match &header {
                Some(header) => {
                    etc_engine::td::TdStore::new(reader).header_td_or_compute(header.hash())?
                }
                None => None,
            };
            Ok::<_, reth_provider::ProviderError>((header, td))
        })
        .await;
    if let Ok(Ok((Some(header), td))) = start {
        let header: SealedHeader = header;
        info!(target: "etc::sync", "{}", head_line(header.number, header.hash(), td));
    }

    let mut ticks = interval_at(tokio::time::Instant::now() + REPORT_INTERVAL, REPORT_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let (mut progress, mut reports, mut peers_due) = (Progress::default(), 0u64, true);
    let (mut window, mut flush_at) = (Imported::default(), None::<tokio::time::Instant>);
    let now = tokio::time::Instant::now;
    let mut written = now().checked_sub(IMPORTED_WINDOW).unwrap_or_else(now);
    loop {
        tokio::select! {
            _ = ticks.tick() => {
                let peers = network.num_connected_peers();
                let snapshot = view.borrow().clone();
                let reader = provider.clone();
                match executor.spawn_blocking(move || read_facts(&reader)).await {
                    Ok(Ok(facts)) => {
                        let phase = phase(&snapshot, &facts, peers);
                        let secs = began.elapsed().as_secs_f64();
                        if let Some(line) = progress.line(secs, phase, &facts, &snapshot, peers) {
                            info!(target: "etc::sync", "{line}");
                        }
                    }
                    Ok(Err(err)) => {
                        debug!(target: "etc::sync", %err, "could not read the checkpoints")
                    }
                    Err(err) => debug!(target: "etc::sync", %err, "the checkpoint read failed"),
                }
                peers_due |= reports.is_multiple_of(PEERS_EVERY);
                // Not before the driver has published its first view of the peers.
                if peers_due && peers > 0 && snapshot.peers_known > 0 {
                    peers_due = false;
                    let asked = timeout(Duration::from_secs(5), network.get_all_peers());
                    let versions: Vec<Arc<str>> = asked
                        .await
                        .ok()
                        .and_then(Result::ok)
                        .map(|all| all.into_iter().map(|peer| peer.client_version).collect())
                        .unwrap_or_default();
                    let line = peers_line(peers, snapshot.peers_usable, &versions);
                    info!(target: "etc::sync", "{line}");
                }
                reports += 1;
            }
            event = events.next() => match event {
                Some(ConsensusEngineEvent::CanonicalBlockAdded(executed, took)) => {
                    let block = executed.sealed_block();
                    window.push(
                        block.number(),
                        block.hash(),
                        block.body().transaction_count(),
                        block.gas_used(),
                        took,
                    );
                    let due = written + IMPORTED_WINDOW;
                    if tokio::time::Instant::now() >= due {
                        flush(&mut window, &network, &mut written);
                        flush_at = None;
                    } else {
                        flush_at = Some(due);
                    }
                }
                Some(_) => {}
                None => break,
            },
            () = async move { sleep_until(flush_at.unwrap_or_else(now)).await },
                if flush_at.is_some() => {
                flush(&mut window, &network, &mut written);
                flush_at = None;
            }
            notification = canonical.recv() => match notification {
                Ok(CanonStateNotification::Reorg { old, new }) => {
                    let range = |chain: &Arc<reth_provider::Chain<EthPrimitives>>| {
                        (chain.first().number(), chain.tip().number())
                    };
                    let line = reorg_line(range(&old), range(&new), new.tip().hash());
                    info!(target: "etc::chain", "{line}");
                }
                Ok(CanonStateNotification::Commit { .. }) | Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => break,
            },
        }
    }
}

/// Writes the imported blocks, if any, and starts the next window.
fn flush<N: PeersInfo>(window: &mut Imported, network: &N, written: &mut tokio::time::Instant) {
    if window.is_empty() {
        return;
    }
    info!(target: "etc::chain", "{}", std::mem::take(window).line(network.num_connected_peers()));
    *written = tokio::time::Instant::now();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts(best: u64, stages: [u64; 13]) -> Facts {
        Facts { best, stages, gas: None }
    }

    /// A pipeline running a chunk `from..=to`: the stages up to `stage` are done.
    fn running(from: u64, to: u64, done: usize, at: u64) -> Facts {
        let mut stages = [from; 13];
        for (index, slot) in stages.iter_mut().enumerate() {
            if index == 0 || index < done {
                *slot = to;
            }
        }
        if done < 13 {
            stages[done] = at;
        }
        facts(to, stages)
    }

    #[test]
    fn a_number_is_grouped_by_thousands() {
        assert_eq!(fmt_int(0), "0");
        assert_eq!(fmt_int(999), "999");
        assert_eq!(fmt_int(1_000), "1,000");
        assert_eq!(fmt_int(17_330_000), "17,330,000");
        assert_eq!(group("41484487310"), "41,484,487,310");
    }

    #[test]
    fn a_percentage_rounds_down_and_is_clamped() {
        assert_eq!(percent(0, 100), 0.0);
        assert_eq!(percent(1, 3), 33.33);
        assert_eq!(percent(99_999, 100_000), 99.99);
        assert_eq!(percent(7, 5), 100.0);
        assert_eq!(percent(0, 0), 100.0);
    }

    #[test]
    fn a_meter_reports_the_speed_now_and_since_the_start() {
        let mut meter = Meter::default();
        let first = meter.sample(10.0, 100);
        assert_eq!((first.now, first.avg), (None, None));
        let second = meter.sample(20.0, 600);
        assert_eq!((second.now, second.avg), (Some(50.0), Some(50.0)));
        let third = meter.sample(30.0, 700);
        assert_eq!((third.now, third.avg), (Some(10.0), Some(30.0)));
        // A counter that restarted is no progress, never a negative speed.
        let restarted = meter.sample(40.0, 5);
        assert_eq!(restarted.now, Some(0.0));
        // The same instant has no speed.
        assert_eq!(meter.sample(40.0, 9).now, None);
    }

    #[test]
    fn the_eta_needs_a_speed() {
        assert_eq!(eta(1_000, Some(10.0)), Some(Duration::from_secs(100)));
        assert_eq!(eta(1_000, Some(0.0)), None);
        assert_eq!(eta(1_000, None), None);
        assert_eq!(eta(0, Some(5.0)), Some(Duration::ZERO));
        assert_eq!(eta(1, Some(f64::NAN)), None);
    }

    #[test]
    fn a_time_is_shown_in_its_two_largest_units() {
        assert_eq!(fmt_eta(Duration::from_secs(37)), "37s");
        assert_eq!(fmt_eta(Duration::from_secs(4 * 60 + 12)), "4m 12s");
        assert_eq!(fmt_eta(Duration::from_secs(3 * 3600 + 5 * 60 + 59)), "3h 05m");
        assert_eq!(fmt_eta(Duration::from_secs(2 * 86_400 + 3 * 3600 + 59)), "2d 03h");
    }

    #[test]
    fn a_rate_is_a_dash_when_unknown() {
        assert_eq!(fmt_rate(None), "-");
        assert_eq!(fmt_rate(Some(3.2468)), "3.2");
        assert_eq!(fmt_rate(Some(2_617.4)), "2,617");
    }

    #[test]
    fn a_hash_is_shortened_to_its_ends() {
        let hash = B256::from_slice(&(0u8..32).collect::<Vec<_>>());
        assert_eq!(short_hash(hash), "0x0001..1e1f");
    }

    #[test]
    fn the_best_known_number_is_the_highest_the_peers_and_the_target_show() {
        let hash = B256::repeat_byte(1);
        let mut view = SyncView::default();
        assert_eq!(view.best_known(), None);
        view.target = Some(TargetView { head: 200_000, from: 100_000, chunk: true });
        assert_eq!(view.best_known(), Some(200_000));
        view.best = Some(BestPeer { hash, td: U256::from(9), number: None });
        // A claim that is not the best peer's says nothing about it.
        view.claim = Some((B256::repeat_byte(2), 17_000_000));
        assert_eq!(view.best_known(), Some(200_000));
        view.claim = Some((hash, 17_330_000));
        assert_eq!(view.best_known(), Some(17_330_000));
        view.best = Some(BestPeer { hash, td: U256::from(9), number: Some(17_330_005) });
        assert_eq!(view.best_known(), Some(17_330_005));
    }

    #[test]
    fn the_phase_is_waiting_without_peers_whatever_else_there_is() {
        let view = SyncView::default();
        assert_eq!(phase(&view, &running(0, 100, 1, 50), 0), Phase::Waiting);
        assert_eq!(phase(&view, &facts(5, [5; 13]), 0), Phase::Waiting);
    }

    #[test]
    fn the_phase_follows_the_first_stage_that_has_not_reached_the_chunk() {
        let view = SyncView::default();
        // Bodies at 40 of a chunk 0..=100.
        let phase_of = |facts| phase(&view, &facts, 5);
        assert_eq!(
            phase_of(running(0, 100, 1, 40)),
            Phase::Pipeline { stage: StageId::Bodies, done: 40, of: 100 }
        );
        assert_eq!(
            phase_of(running(0, 100, 3, 0)),
            Phase::Pipeline { stage: StageId::Execution, done: 0, of: 100 }
        );
        // Everything but the Finish stage is at the tip: Finish is what runs.
        let mut stages = [100; 13];
        stages[12] = 0;
        assert_eq!(
            phase_of(facts(100, stages)),
            Phase::Pipeline { stage: StageId::Finish, done: 0, of: 100 }
        );
    }

    #[test]
    fn the_phase_without_a_pipeline_run_is_what_the_driver_says() {
        let mut view = SyncView::default();
        let idle = facts(100, [100; 13]);
        assert_eq!(phase(&view, &idle, 5), Phase::Idle);
        view.target = Some(TargetView { head: 200, from: 100, chunk: false });
        assert_eq!(phase(&view, &idle, 5), Phase::Live { target: 200 });
        view.target = Some(TargetView { head: 200, from: 100, chunk: true });
        assert_eq!(phase(&view, &idle, 5), Phase::Handed { to: 200 });
        // A target the head has reached is over, whatever the view still says.
        view.target = Some(TargetView { head: 100, from: 50, chunk: true });
        assert_eq!(phase(&view, &idle, 5), Phase::Idle);
        view.target = Some(TargetView { head: 200, from: 100, chunk: true });
        let walk = WalkView { stage: WalkStage::Headers, done: 10, of: 100 };
        view.walk = Some(walk);
        assert_eq!(phase(&view, &idle, 5), Phase::Walk(walk));
    }

    #[test]
    fn the_head_is_the_finished_block_while_the_pipeline_runs() {
        assert_eq!(running(100, 200, 2, 150).head(), 100);
        assert_eq!(facts(300, [300; 13]).head(), 300);
    }

    fn view_with_best(number: u64) -> SyncView {
        SyncView {
            peers_known: 13,
            peers_usable: 12,
            best: Some(BestPeer { hash: B256::ZERO, td: U256::ZERO, number: Some(number) }),
            ..SyncView::default()
        }
    }

    #[test]
    fn no_progress_line_without_a_catch_up() {
        let mut progress = Progress::default();
        let view = SyncView::default();
        assert_eq!(progress.line(10.0, Phase::Idle, &facts(5, [5; 13]), &view, 3), None);
    }

    #[test]
    fn waiting_for_peers_says_for_how_long() {
        let mut progress = Progress::default();
        let line = progress
            .line(30.2, Phase::Waiting, &Facts::default(), &SyncView::default(), 0)
            .unwrap();
        assert_eq!(line, "Waiting for peers... 30s");
    }

    #[test]
    fn a_pipeline_line_has_the_stage_the_chunk_the_head_the_speed_and_the_peers() {
        let mut progress = Progress::default();
        let view = view_with_best(17_330_000);
        let facts_at = |at| running(500_000, 600_000, 1, at);
        let phase_at = |at| phase(&view, &facts_at(at), 13);

        let first = progress.line(100.0, phase_at(520_000), &facts_at(520_000), &view, 13).unwrap();
        assert_eq!(
            first,
            "Syncing Bodies             |     20,000 /    100,000 ( 20.00%) | now - blocks/s \
             | head #500,000 of #17,330,000 (2.88%) | avg - blocks/s | peers 13 (12 usable)"
        );
        let second =
            progress.line(110.0, phase_at(570_000), &facts_at(570_000), &view, 13).unwrap();
        assert!(second.contains("now 5,000 blocks/s"), "{second}");
        assert!(second.contains("70,000 /    100,000 ( 70.00%)"), "{second}");
        assert!(second.contains("head #500,000 of #17,330,000"), "{second}");
    }

    #[test]
    fn the_average_speed_and_the_eta_are_the_chains_since_the_catch_up_began() {
        let mut progress = Progress::default();
        let view = view_with_best(1_000_000);
        // The head finishes 100,000 blocks in 50 seconds: 2,000 blocks/s, 900,000 to go.
        let at_start = running(0, 100_000, 1, 10);
        let phase_start = phase(&view, &at_start, 5);
        progress.line(0.0, phase_start, &at_start, &view, 5);
        let at_end = facts(100_000, [100_000; 13]);
        let walk = WalkView { stage: WalkStage::Headers, done: 1, of: 100_000 };
        let line = progress
            .line(50.0, Phase::Walk(walk), &at_end, &view, 5)
            .unwrap();
        assert!(line.contains("avg 2,000 blocks/s"), "{line}");
        assert!(line.contains("ETA 7m 30s"), "{line}");
        assert!(line.contains("head #100,000 of #1,000,000 (10.00%)"), "{line}");
    }

    #[test]
    fn the_execution_stage_adds_the_gas_speed() {
        let mut progress = Progress::default();
        let view = view_with_best(1_000);
        let mut at = running(0, 1_000, 3, 100);
        at.gas = Some((10_000_000, 90_000_000));
        let phase_at = phase(&view, &at, 5);
        let first = progress.line(10.0, phase_at, &at, &view, 5).unwrap();
        assert!(first.contains("now - blocks/s, - MGas/s"), "{first}");
        let mut later = running(0, 1_000, 3, 200);
        later.gas = Some((70_000_000, 90_000_000));
        let second = progress.line(20.0, phase(&view, &later, 5), &later, &view, 5).unwrap();
        assert!(second.contains("MGas/s"), "{second}");
        assert!(second.contains("6.0 MGas/s"), "{second}");
        assert!(second.starts_with("Syncing Execution"), "{second}");
    }

    #[test]
    fn a_line_that_says_the_same_is_written_once_a_minute() {
        let mut progress = Progress::default();
        let view = view_with_best(1_000);
        let at = running(0, 1_000, 1, 100);
        let phase_at = phase(&view, &at, 5);
        assert!(progress.line(10.0, phase_at, &at, &view, 5).is_some());
        let mut written = 0;
        for report in 2..=13 {
            if progress.line(report as f64 * 10.0, phase_at, &at, &view, 5).is_some() {
                written += 1;
            }
        }
        // Twelve reports of the same numbers: the sixth and the twelfth are written.
        assert_eq!(written, 2);
        // A change is written at once.
        let moved = running(0, 1_000, 1, 200);
        assert!(progress.line(140.0, phase(&view, &moved, 5), &moved, &view, 5).is_some());
    }

    #[test]
    fn the_meters_start_again_when_the_stage_changes() {
        let mut progress = Progress::default();
        let view = view_with_best(1_000);
        let bodies = running(0, 1_000, 1, 500);
        progress.line(10.0, phase(&view, &bodies, 5), &bodies, &view, 5);
        let senders = running(0, 1_000, 2, 100);
        let line = progress.line(20.0, phase(&view, &senders, 5), &senders, &view, 5).unwrap();
        assert!(line.starts_with("Syncing SenderRecovery"), "{line}");
        assert!(line.contains("now - blocks/s"), "{line}");
    }

    #[test]
    fn a_walk_line_counts_headers_and_then_seals() {
        let mut progress = Progress::default();
        let mut view = view_with_best(17_330_000);
        let idle = facts(1_000_000, [1_000_000; 13]);
        view.walk = Some(WalkView { stage: WalkStage::Headers, done: 40_000, of: 100_000 });
        let line = progress.line(10.0, phase(&view, &idle, 13), &idle, &view, 13).unwrap();
        assert!(line.starts_with("Syncing Headers"), "{line}");
        assert!(line.contains("40,000 /    100,000 ( 40.00%)"), "{line}");
        assert!(line.contains("headers/s"), "{line}");
        view.walk = Some(WalkView { stage: WalkStage::Seals, done: 8_192, of: 100_000 });
        let line = progress.line(20.0, phase(&view, &idle, 13), &idle, &view, 13).unwrap();
        assert!(line.starts_with("Syncing Seals"), "{line}");
        assert!(line.contains("seals/s"), "{line}");
    }

    #[test]
    fn the_peers_line_groups_the_clients() {
        let versions: Vec<Arc<str>> = [
            "CoreGeth/v1.12.20-stable-31aa9dd1/linux-amd64/go1.21.13",
            "CoreGeth/v1.12.19-stable/linux-amd64/go1.21.13",
            "retc/v0.1.0/macos-aarch64",
            "besu/v24.1",
            "",
        ]
        .into_iter()
        .map(Arc::from)
        .collect();
        assert_eq!(
            peers_line(5, 4, &versions),
            "Peers: 5 | usable as sync source: 4 | \
             CoreGeth (40%), besu (20%), retc (20%), unknown (20%)"
        );
        assert_eq!(peers_line(0, 0, &[]), "Peers: 0 | usable as sync source: 0");
    }

    #[test]
    fn imported_blocks_are_one_line() {
        let hash = B256::repeat_byte(0xab);
        let mut window = Imported::default();
        assert!(window.is_empty());
        window.push(17_330_101, hash, 3, 210_000, Duration::from_micros(12_400));
        assert_eq!(
            window.line(13),
            "Imported #17,330,101 (0xabab..abab) | 3 txs | 0.21 MGas | 12.4 ms | 16.9 MGas/s \
             | peers 13"
        );
        window.push(17_330_102, hash, 0, 0, Duration::from_millis(1));
        window.push(17_330_103, hash, 9, 790_000, Duration::from_micros(7_600));
        let line = window.line(2);
        assert_eq!(
            line,
            "Imported #17,330,101..#17,330,103 (3 blocks, head 0xabab..abab) | 12 txs | \
             1.00 MGas | 21.0 ms | 47.6 MGas/s | peers 2"
        );
    }

    #[test]
    fn imported_blocks_of_no_time_have_no_speed() {
        let mut window = Imported::default();
        window.push(1, B256::ZERO, 0, 0, Duration::ZERO);
        assert!(window.line(0).contains("| - MGas/s |"), "{}", window.line(0));
    }

    #[test]
    fn a_reorg_says_what_replaced_what() {
        assert_eq!(
            reorg_line((100, 101), (100, 102), B256::repeat_byte(1)),
            "Reorg: 2 blocks #100..#101 replaced by 3 blocks #100..#102 | \
             new head #102 (0x0101..0101)"
        );
    }

    #[test]
    fn the_head_line_says_when_the_total_difficulty_is_not_indexed() {
        let hash = B256::repeat_byte(2);
        assert_eq!(
            head_line(5, hash, Some(U256::from(41_484_487_310u64))),
            "Chain head #5 (0x0202..0202) | total difficulty 41,484,487,310"
        );
        assert!(head_line(5, hash, None).ends_with("not indexed yet"));
    }

    #[test]
    fn the_view_is_shared_by_whoever_holds_the_sender() {
        let tx = SyncViewTx::default();
        let rx = tx.subscribe();
        let other = tx.clone();
        tx.update(|view| view.peers_known = 3);
        let walk = WalkView { stage: WalkStage::Headers, done: 1, of: 2 };
        other.update(|view| view.walk = Some(walk));
        let seen = rx.borrow().clone();
        assert_eq!(seen.peers_known, 3);
        assert!(seen.walk.is_some());
        assert_eq!(tx.get(), seen);
    }
}

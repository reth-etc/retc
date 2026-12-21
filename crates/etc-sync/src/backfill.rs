//! The engine's backfill: [`EtcBackfillSync`] takes the verified [`Chunk`] the driver left in the
//! [`BackfillEnd`], checks it again with the head frozen, writes its headers in sub-chunks and
//! runs the staged pipeline over each. Nothing of a chunk is on disk before this writes it.
//!
//! A run that declines before the database is touched ends with `NoProgress { block_number: None }`
//! and a [`VerdictKind`] for the driver. A fork below the database tip is unwound under a fork
//! mark ([`ForkMarkStore`]), and the node never rests below the block that beats the old head.
//! Up to that block and in a chunk's last [`VERIFIED_TAIL`] blocks each block is a sub-chunk of
//! its own, so that its state root is checked.
//!
//! Design: `docs/architecture/sync.md`, sections "The backfill", "The fork mark and the crash
//! window" and "Verdicts".

#[cfg(any(test, feature = "test-utils"))]
use crate::link::LinkRegistry;
use crate::{
    driver::is_better_head,
    fork_mark::{ForkMark, ForkMarkStore},
    link::{ActiveRun, BackfillEnd, Chunk, VerdictKind},
};
use alloy_consensus::Header;
use alloy_eips::eip1898::BlockWithParent;
use alloy_primitives::{BlockHash, BlockNumber, B256};
use etc_engine::td::TdStore;
use futures::FutureExt;
use reth_config::config::StageConfig;
use reth_consensus::noop::NoopConsensus;
use reth_db_api::{cursor::DbCursorRW, tables, transaction::DbTxMut, RawKey, RawTable, RawValue};
use reth_downloaders::{bodies::noop::NoopBodiesDownloader, headers::noop::NoopHeaderDownloader};
use reth_engine_tree::backfill::{BackfillAction, BackfillEvent, BackfillSync};
use reth_ethereum_primitives::{Block, EthPrimitives};
use reth_etl::Collector;
use reth_evm::noop::NoopEvmConfig;
use reth_node_builder::sync::{BackfillContext, BackfillSyncBuilder};
use reth_primitives_traits::SealedHeader;
use reth_provider::{
    providers::{ProviderNodeTypes, StaticFileWriter},
    BlockHashReader, DBProvider, DatabaseProviderFactory, HeaderSyncGapProvider, MetadataProvider,
    ProviderFactory, StageCheckpointReader, StageCheckpointWriter, StaticFileProviderFactory,
    StaticFileSegment,
};
use reth_stages::{
    sets::DefaultStages,
    stages::{EraImportSource, EraStage},
};
use reth_stages_api::{
    ControlFlow, ExecInput, Pipeline, PipelineBuilder, PipelineError, PipelineTarget,
    PipelineWithResult, StageSet, UnwindInput,
};
use reth_stages_types::{
    CheckpointBlockRange, EntitiesCheckpoint, HeadersCheckpoint, StageCheckpoint, StageId,
};
use reth_static_file::StaticFileProducer;
use reth_tasks::Runtime;
use std::{
    fmt,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    task::{ready, Context, Poll, Waker},
    time::{Duration, Instant},
};
use tokio::sync::oneshot;
use tracing::{debug, error, info, warn};

#[cfg(any(test, feature = "test-utils"))]
mod fork_hold;
#[cfg(any(test, feature = "test-utils"))]
pub use fork_hold::ForkHold;

/// Bytes the ETL collector buffers before it sorts and flushes to disk: the stage's default
/// (`EtlConfig::default().file_size`) halved, as `HeaderStage::new` does for its hash index.
const ETL_BUFFER_BYTES: usize = 250 * 1024 * 1024;

/// Canonical blocks one batch of the total-difficulty indexing after a chunk covers: the same
/// as the indexer's own.
const INDEX_BATCH: u64 = 10_000;

/// Headers written and run through the pipeline at a time (one sub-chunk). Reth's `HeaderStage`
/// checkpoints only when its whole gap is downloaded; sub-chunks make a restart lose at most one.
pub const WRITE_CHUNK: u64 = 100_000;

/// The last blocks of every chunk whose state roots are checked one by one, each a sub-chunk of
/// its own (Reth's Merkle stage checks the end of a range only). A wrong root then needs more
/// than this many blocks of work on top in a catch-up; 1,024 cost minutes per chunk on macOS.
pub const VERIFIED_TAIL: u64 = 128;

/// How long a pipeline run of the backfill may go without any stage checkpoint moving before it
/// is given up (`run_watched`): Reth's bodies downloader asks for a missing body for ever, so a
/// peer that withholds one would hold the run and the engine. The driver's stall clock
/// (`SYNC_TARGET_STALL`) does not run meanwhile; given up only at a pending await, never inside a
/// stage.
pub const BACKFILL_STALL: Duration = Duration::from_mins(5);

/// How long the reset of the bodies downloader after a stalled run waits, twice, for a response
/// that was already on its way (`reset_bodies`).
const DRAIN_SETTLE: Duration = Duration::from_millis(250);

/// The most responses `reset_bodies` throws away: Reth's task downloader holds four in its
/// channel and has at most one more in hand, so this bound is never reached by it.
const DRAIN_LIMIT: usize = 64;

/// Counts what an [`EtcBackfillSync`] saw, so a test can tell the wrapper really ran.
#[derive(Debug, Clone, Default)]
pub struct BackfillProbe {
    starts: Arc<AtomicUsize>,
    finishes: Arc<AtomicUsize>,
}

impl BackfillProbe {
    /// Backfill runs requested by the engine.
    pub fn starts(&self) -> usize {
        self.starts.load(Ordering::SeqCst)
    }

    /// Backfill runs that finished, successfully or not.
    pub fn finishes(&self) -> usize {
        self.finishes.load(Ordering::SeqCst)
    }
}

/// How the backfill finds its link: given, or looked up by the node's static files directory.
#[derive(Debug)]
enum LinkSource {
    Fixed(BackfillEnd),
    #[cfg(any(test, feature = "test-utils"))]
    Registry(LinkRegistry),
}

impl LinkSource {
    // Only the registry arm reads `static_files`.
    #[cfg_attr(not(any(test, feature = "test-utils")), allow(unused_variables))]
    fn resolve(self, static_files: &Path) -> BackfillEnd {
        match self {
            Self::Fixed(link) => link,
            #[cfg(any(test, feature = "test-utils"))]
            Self::Registry(registry) => registry.backfill_end(static_files),
        }
    }
}

/// Builds the [`EtcBackfillSync`] the engine hands long-range sync to; pass it to
/// `EngineNodeLauncher::with_backfill`. Every constructor takes a link, so the backfill always
/// consumes the driver's chunks of headers.
#[derive(Debug)]
pub struct EtcBackfill {
    probe: BackfillProbe,
    link: LinkSource,
    /// Where the ETL collector of [`write_headers`] spills: `<datadir>/etl-tmp`. Derived from
    /// the static files directory (`<datadir>/static_files`) when not given.
    etl_dir: Option<PathBuf>,
    chunk: u64,
    /// [`VERIFIED_TAIL`], or what a test set.
    tail: Option<u64>,
    /// [`BACKFILL_STALL`], or what a test set.
    stall: Duration,
    /// Whether [`BackfillSyncBuilder::recover`] settled the fork mark: `build` leaves it alone.
    settled: bool,
    #[cfg(any(test, feature = "test-utils"))]
    fork_hold: ForkHold,
}

impl EtcBackfill {
    /// A backfill that consumes the chunks the driver hands over and reports to it through `link`.
    /// `etl_dir` is `<datadir>/etl-tmp`.
    pub fn new(link: BackfillEnd, etl_dir: PathBuf) -> Self {
        Self {
            probe: BackfillProbe::default(),
            link: LinkSource::Fixed(link),
            etl_dir: Some(etl_dir),
            chunk: WRITE_CHUNK,
            tail: Some(VERIFIED_TAIL),
            stall: BACKFILL_STALL,
            settled: false,
            #[cfg(any(test, feature = "test-utils"))]
            fork_hold: ForkHold::default(),
        }
    }

    /// Sets how many headers are written and run through the pipeline at a time. Tests lower it
    /// to exercise chunking on short chains.
    #[must_use]
    pub fn with_chunk_size(mut self, chunk: u64) -> Self {
        self.chunk = chunk.max(1);
        self
    }

    /// Sets how many of a chunk's last blocks are run one by one ([`VERIFIED_TAIL`]); `None` also
    /// runs a fork's blocks up to the one that beats the old head in bulk. Tests lower it.
    #[must_use]
    pub fn with_verified_tail(mut self, tail: Option<u64>) -> Self {
        self.tail = tail.map(|tail| tail.max(1));
        self
    }

    /// Sets how long a pipeline run may go without any stage checkpoint moving before it is given
    /// up ([`BACKFILL_STALL`]). Tests lower it so that a withheld body does not take minutes.
    #[must_use]
    pub fn with_stall(mut self, stall: Duration) -> Self {
        self.stall = stall.max(Duration::from_millis(1));
        self
    }

    /// Reports the runs of the backfill this builds through `probe`.
    #[must_use]
    pub fn with_probe(mut self, probe: BackfillProbe) -> Self {
        self.probe = probe;
        self
    }
}

impl<N: ProviderNodeTypes<Primitives = EthPrimitives>, C> BackfillSyncBuilder<N, C>
    for EtcBackfill
{
    type Backfill = EtcBackfillSync<N>;

    /// Rolls a node that rests on a fork's prefix back to the fork's base, before Reth reads the
    /// head for anything (`settle_fork_mark`).
    fn recover(&mut self, factory: &ProviderFactory<N>) -> eyre::Result<()> {
        self.settled = settle_fork_mark(factory, |base| {
            unwind_pipeline(factory)?
                .unwind(base, None)
                .map_err(|err| eyre::eyre!("unwinding to the fork mark's base {base}: {err}"))
        })?;
        Ok(())
    }

    fn build(self, ctx: BackfillContext<N, C>) -> eyre::Result<Self::Backfill> {
        let runtime = ctx.runtime().clone();
        let factory = ctx.provider_factory().clone();
        let static_files = factory.static_file_provider().directory().to_path_buf();
        let link = self.link.resolve(&static_files);
        let etl_dir = self
            .etl_dir
            .unwrap_or_else(|| static_files.parent().unwrap_or(&static_files).join("etl-tmp"));
        // `recover` settled the mark, unless Reth's launch had to recover first. A mark that
        // protects nothing is dropped; one that cannot be read is not: the node does not start.
        if !self.settled {
            drop_idle_mark(&factory)?;
        }
        let shared = Arc::new(Shared {
            factory,
            runtime,
            link,
            etl_dir,
            chunk: self.chunk,
            tail: self.tail,
            stall: self.stall,
            stop: AtomicBool::new(false),
            #[cfg(test)]
            stop_after_chunks: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-utils"))]
            fork_hold: self.fork_hold,
        });
        Ok(EtcBackfillSync {
            shared,
            state: State::Idle(Some(Box::new(ctx.into_pipeline()))),
            pending: None,
            probe: self.probe,
        })
    }
}

/// What the task of a run needs, shared with the backfill that spawned it.
struct Shared<N: ProviderNodeTypes> {
    factory: ProviderFactory<N>,
    runtime: Runtime,
    link: BackfillEnd,
    etl_dir: PathBuf,
    /// Headers written and run through the pipeline at a time ([`WRITE_CHUNK`]).
    chunk: u64,
    /// The blocks of a chunk's tail run one by one ([`VERIFIED_TAIL`]), and those of a fork's
    /// window ([`Plan::alone`]); `None`: neither.
    tail: Option<u64>,
    /// How long a pipeline run may go without any stage checkpoint moving ([`BACKFILL_STALL`]).
    stall: Duration,
    /// Set when the backfill is dropped (the node shuts down): a run stops at its next sub-chunk
    /// boundary, where everything it did has committed.
    stop: AtomicBool,
    /// Tests: stop after this many sub-chunks, as a shutdown or a crash would (0: never).
    #[cfg(test)]
    stop_after_chunks: AtomicUsize,
    /// Tests: where a fork run waits before its fork mark.
    #[cfg(any(test, feature = "test-utils"))]
    fork_hold: ForkHold,
}

impl<N: ProviderNodeTypes> fmt::Debug for Shared<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shared").field("chunk", &self.chunk).finish_non_exhaustive()
    }
}

/// The engine's backfill, see the module documentation.
#[derive(Debug)]
pub struct EtcBackfillSync<N: ProviderNodeTypes> {
    shared: Arc<Shared<N>>,
    /// The pipeline while idle, the result of the run while it runs.
    state: State<N>,
    /// The run the engine asked for, started on the next poll.
    pending: Option<ActiveRun>,
    probe: BackfillProbe,
}

enum State<N: ProviderNodeTypes> {
    Idle(Option<Box<Pipeline<N>>>),
    Running(oneshot::Receiver<PipelineWithResult<N>>),
    /// The node's shutdown dropped the run, and the pipeline with it.
    Stopped,
}

impl<N: ProviderNodeTypes> fmt::Debug for State<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Idle(_) => f.write_str("Idle"),
            Self::Running(_) => f.write_str("Running"),
            Self::Stopped => f.write_str("Stopped"),
        }
    }
}

impl<N: ProviderNodeTypes> Drop for EtcBackfillSync<N> {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
    }
}

impl<N> BackfillSync for EtcBackfillSync<N>
where
    N: ProviderNodeTypes<Primitives = EthPrimitives>,
{
    fn on_action(&mut self, action: BackfillAction) {
        if matches!(action, BackfillAction::Start(_)) {
            self.probe.starts.fetch_add(1, Ordering::SeqCst);
        }
        match action {
            // The zero hash is never a target (as in Reth's own backfill).
            BackfillAction::Start(target)
                if target.sync_target().is_some_and(|hash| hash.is_zero()) => {}
            BackfillAction::Start(target) => {
                self.pending = Some(self.shared.link.begin(target));
            }
            // A run does not follow the engine's head: its target is fixed when it starts.
            BackfillAction::UpdateTarget(_) | BackfillAction::UpdateFinalized(_) => {}
        }
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<BackfillEvent> {
        if let State::Idle(pipeline) = &mut self.state &&
            let Some(active) = self.pending.take()
        {
            let target = active.target();
            let pipeline = pipeline.take().expect("an idle backfill owns its pipeline");
            let (tx, rx) = oneshot::channel();
            let shared = self.shared.clone();
            self.shared.runtime.spawn_critical_blocking_task("etc backfill task", async move {
                let result = run(shared, pipeline, active).await;
                let _ = tx.send(result);
            });
            self.state = State::Running(rx);
            return Poll::Ready(BackfillEvent::Started(target));
        }
        let State::Running(result) = &mut self.state else { return Poll::Pending };
        let event = match ready!(result.poll_unpin(cx)) {
            Ok((pipeline, result)) => {
                self.state = State::Idle(Some(Box::new(pipeline)));
                self.probe.finishes.fetch_add(1, Ordering::SeqCst);
                BackfillEvent::Finished(result)
            }
            // UPSTREAM SHIM (docs/UPSTREAM_SHIMS.md, item 8): a shutdown drops the task before
            // the engine is told to terminate. Reported, it would end the engine's loop without
            // `Terminate`: nothing saved, and the engine's thread left holding the database.
            Err(_) if self.shared.runtime.on_shutdown_signal().clone().now_or_never().is_some() => {
                self.state = State::Stopped;
                return Poll::Pending;
            }
            Err(error) => BackfillEvent::TaskDropped(error.to_string()),
        };
        Poll::Ready(event)
    }
}

/// One run of the backfill, on a blocking thread: the pipeline and the database are used
/// synchronously here, as the engine's own backfill does.
async fn run<N>(
    shared: Arc<Shared<N>>,
    pipeline: Box<Pipeline<N>>,
    active: ActiveRun,
) -> PipelineWithResult<N>
where
    N: ProviderNodeTypes<Primitives = EthPrimitives>,
{
    let mut pipeline = *pipeline;
    let target = active.target();
    let PipelineTarget::Sync(_) = target else {
        // The engine never asks for an unwind; if it did, the pipeline's own run does it.
        active.finish(None);
        return pipeline.run_as_fut(Some(target)).await;
    };
    let result = run_sync(&shared, &mut pipeline, active).await;
    (pipeline, result)
}

/// A whole run, whose target is `Sync(head)`: [`sync`], then [`ActiveRun::finish`], which
/// publishes the verdict and lowers the active flag, both before the engine hears the run
/// finished, so the driver gives the target up before its next tick sends the update again.
async fn run_sync<N>(
    shared: &Shared<N>,
    pipeline: &mut Pipeline<N>,
    active: ActiveRun,
) -> Result<ControlFlow, PipelineError>
where
    N: ProviderNodeTypes<Primitives = EthPrimitives>,
{
    let PipelineTarget::Sync(head) = active.target() else {
        unreachable!("`run` handles the other targets")
    };
    let mut verdict = None;
    let result = sync(shared, pipeline, head, &mut verdict).await;
    active.finish(verdict);
    result
}

/// What a step of [`sync`] decided before the database was touched.
struct Declined(VerdictKind);

impl<E: fmt::Display> From<E> for Declined {
    fn from(err: E) -> Self {
        Self(VerdictKind::Io(err.to_string()))
    }
}

/// What a run that did nothing for its target ends with: nothing, or what it did before. The
/// verdict is published by [`run_sync`].
fn decline(
    verdict: &mut Option<VerdictKind>,
    kind: VerdictKind,
    done: Option<ControlFlow>,
) -> Result<ControlFlow, PipelineError> {
    *verdict = Some(kind);
    Ok(done.unwrap_or(ControlFlow::NoProgress { block_number: None }))
}

/// Stores the total difficulty of every canonical block above the indexed frontier, in batches,
/// so the driver can compare the local head at once. The stored blocks stay a prefix of the
/// canonical chain, which `TdStore::indexed_frontier` relies on. A failure is left to the indexer.
fn index_canonical<N: ProviderNodeTypes>(shared: &Shared<N>) {
    let store = TdStore::new(shared.factory.clone());
    loop {
        match store.index_canonical(INDEX_BATCH) {
            Ok(Some(_)) => {}
            Ok(None) => return,
            Err(err) => {
                warn!(target: "etc::backfill", %err, "failed to index total difficulty; the indexer will");
                return;
            }
        }
    }
}

/// Syncs the pipeline to the chunk handed over for `head`, see the module documentation. The
/// `verdict` is left for [`run_sync`] to act on.
async fn sync<N>(
    shared: &Shared<N>,
    pipeline: &mut Pipeline<N>,
    head: B256,
    verdict: &mut Option<VerdictKind>,
) -> Result<ControlFlow, PipelineError>
where
    N: ProviderNodeTypes<Primitives = EthPrimitives>,
{
    let link = &shared.link;

    // 0. Finish what an earlier run left half done (an interrupted unwind, a fork that never beat
    //    the head it replaced, a sub-chunk whose headers were written but whose stages did not all
    //    run), whatever the target is. The target is blamed only for a sub-chunk of its own chunk.
    pipeline.resume_unwind()?;
    let mut done = recover_fork(shared, pipeline)?;
    // Where this run rolled the node back to, if it did: a chunk anchored above it is not at fault.
    let mut rolled_back = done.as_ref().and_then(ControlFlow::block_number);
    let (headers, finish) = checkpoints(&shared.factory)?;
    if headers > finish {
        info!(target: "etc::backfill", headers, finish, "finishing an interrupted chunk");
        let tip = shared
            .factory
            .block_hash(headers)?
            .ok_or_else(|| fatal(format!("no header at {headers}")))?;
        let own = link
            .peek_chunk(head, |chunk| chunk.header(headers).map(SealedHeader::hash))
            .flatten() ==
            Some(tip);
        let watched = run_watched(shared, pipeline, tip).await?;
        let ctrl = match watched {
            Watched::Done(ctrl) => Some(ctrl),
            Watched::Stalled => {
                // The interrupted sub-chunk's headers go; the node rests at Finish. Only the chunk
                // of this very target is condemned with it; another target's chunk
                // is synced from where the node rests, or declined as `RolledBack`
                // if it was anchored above it.
                let stored = stored_bodies(&shared.factory)?;
                let rest = give_up_run(shared, pipeline, stored).await?;
                let block = stored + 1;
                if own {
                    link.discard_chunk(head);
                    *verdict = Some(VerdictKind::Stalled { block });
                    return Ok(ControlFlow::Continue { block_number: rest });
                }
                rolled_back = Some(rest);
                done = Some(ControlFlow::Continue { block_number: rest });
                None
            }
        };
        if let Some(ControlFlow::Unwind { target, bad_block }) = ctrl {
            // The node rests where the sub-chunk began, not where the failing stage's checkpoint
            // was. Only the chunk of this very target is condemned with it.
            let bad = bad_block.block.hash;
            let reported = rest_on(pipeline, finish, target, bad_block)?;
            if own {
                link.discard_chunk(head);
                *verdict = Some(VerdictKind::Unwound { bad_block: bad });
            }
            return Ok(reported);
        }
        if let Some(ctrl) = ctrl {
            link.record_progress();
            // The blocks the finished sub-chunk made canonical have no total difficulty yet: store
            // them now so the comparison below can be made at once.
            index_canonical(shared);
            done = Some(ctrl);
        }
    }

    // 1.-3. The checks, which write nothing. The chunk is the run's own from here on.
    let Some(chunk) = link.take_chunk(head) else {
        return decline(verdict, VerdictKind::NoChunk, done);
    };
    let plan = match plan(shared, &chunk) {
        Ok(plan) => plan,
        Err(Declined(VerdictKind::Unattached))
            if rolled_back.is_some_and(|base| chunk.base().number > base) =>
        {
            return decline(verdict, VerdictKind::RolledBack, done);
        }
        Err(Declined(kind)) => return decline(verdict, kind, done),
    };
    let headers = &chunk.headers()[plan.first_index..];
    let tip = chunk.tip();
    // The driver's "Sync target" line says it for the operator; this one is for the file log.
    debug!(
        target: "etc::backfill",
        head = %head,
        number = tip.number,
        attached_at = plan.attachment,
        fork = plan.fork,
        "syncing the chunk"
    );

    // 4. Sub-chunks. A fork is unwound to the attachment right before the first is written.
    #[cfg(any(test, feature = "test-utils"))]
    shared.fork_hold.pass(plan.fork).await;
    if plan.fork {
        // The fork mark first: a crash before the run passes the block that beats the old head
        // is recovered by `recover_fork`, so the node never rests on a prefix of the fork.
        let mark = ForkMark {
            base: plan.attachment,
            first: headers[0].hash(),
            beats_at: plan.first_chunk_reaches.unwrap_or(tip.number),
        };
        if let Err(err) = ForkMarkStore::set(&shared.factory, mark) {
            return decline(verdict, VerdictKind::Io(err.to_string()), done);
        }
        if let Err(err) = pipeline.unwind(plan.attachment, None) {
            // Refused before anything was recorded: the database is as it was. Once recorded,
            // it is not.
            let recorded = shared.factory.provider().and_then(|p| p.pipeline_unwind());
            if matches!(recorded, Ok(None)) {
                return decline(verdict, VerdictKind::UnwindRefused(err.to_string()), done);
            }
            return Err(err);
        }
        link.record_progress();
    }
    let mut next = 0usize;
    let mut wrote = false;
    let mut last = done;
    let mut chunks = 0usize;
    // The chunk ends at this row: its tip, or the parent of the bad block it was cut below.
    let mut limit = headers.len() - 1;
    // The bad block the chunk was cut below: one cut a run.
    let mut bad: Option<Box<BlockWithParent>> = None;
    // The first block whose body never came, once the chunk was cut below it.
    let mut unserved: Option<BlockNumber> = None;
    let index_of = |number: BlockNumber| {
        usize::try_from(number - headers[0].number).expect("a row of the chunk")
    };
    loop {
        // A pass after a cut may have nothing to write: the pipeline kept the headers up to it.
        let end = if next > limit {
            limit
        } else {
            chunk_end(&plan, &headers[..=limit], next, shared.chunk)
        };
        if next <= end {
            // The first write of a run that wrote nothing yet may be refused (the rows must extend
            // the database tip) before it writes.
            match write_headers(&shared.factory, &headers[next..=end], &shared.etl_dir) {
                Ok(_) => wrote = true,
                Err(err)
                    if !wrote && !plan.fork && err.downcast_ref::<HeadersRejected>().is_some() =>
                {
                    return decline(verdict, VerdictKind::Unattached, last);
                }
                Err(err) => return Err(fatal(err)),
            }
            link.record_progress();
        }
        let sub_tip = &headers[end];
        // Where every stage agrees: the node rests here when the pass fails.
        let (_, finish) = checkpoints(&shared.factory)?;
        let ctrl = match run_watched(shared, pipeline, sub_tip.hash()).await? {
            Watched::Done(ctrl) => ctrl,
            Watched::Stalled => {
                let stored = stored_bodies(&shared.factory)?;
                // With every body stored there is nothing to drop, and a pass to the same tip
                // could stall again: each stall cut must shorten the chunk.
                if stored >= sub_tip.number || !may_end_at(&plan, finish, stored) {
                    // Nobody served a body the node may rest above: the sub-chunk's headers go and
                    // the node rests at Finish (below the block that beats the old head, at the
                    // attachment, an ancestor of both chains: I1). The mark goes as after an
                    // invalid block. Not a proof of fault: nothing is marked invalid.
                    let mut rest = give_up_run(shared, pipeline, stored).await?;
                    if plan.floor(rest) < rest {
                        rest = plan.floor(rest);
                        pipeline.unwind(rest, None)?;
                    }
                    clear_mark(&shared.factory);
                    let block = unserved.unwrap_or(stored + 1);
                    return Ok(ended(verdict, bad, Some(block), rest, None));
                }
                // The bodies up to `stored` are stored: the headers above go and the chunk ends
                // there. The pass to it requests no body; a stall in it gives the run up above.
                warn!(target: "etc::backfill", stored, finish, stall = ?shared.stall, "no stage of the backfill moved; ending the chunk at the last stored body");
                drop_above(shared, pipeline, stored).await?;
                unserved.get_or_insert(stored + 1);
                limit = index_of(stored);
                next = limit + 1;
                continue;
            }
        };
        let ctrl = match ctrl {
            ControlFlow::Unwind { target, bad_block } => {
                // The pipeline unwound itself to `target`. The chunk ends at the bad block's parent
                // if the node may rest there; the pass to it is what verifies it.
                let keep = if bad.is_none() { row_below(headers, &bad_block) } else { None }
                    .filter(|&keep| {
                        let number = headers[keep].number;
                        (finish..=number).contains(&target) && may_end_at(&plan, finish, number)
                    });
                let Some(keep) = keep else {
                    // Nothing to cut, or a second bad block, lower than the first: the pass ran
                    // below it. The stages after the failing one may lag behind `target`.
                    let hash = bad_block.block.hash;
                    warn!(target: "etc::backfill", bad = %hash, target, finish, "the pipeline unwound on a chunk; resting on Finish");
                    let reported = rest_on(pipeline, plan.floor(finish), target, bad_block)?;
                    clear_mark(&shared.factory);
                    *verdict = Some(VerdictKind::Unwound { bad_block: hash });
                    return Ok(reported);
                };
                warn!(target: "etc::backfill", bad = %bad_block.block.hash, target, keep = headers[keep].number, "the pipeline unwound on a chunk; ending it below the bad block");
                (limit, next, bad) = (keep, index_of(target + 1), Some(bad_block));
                continue;
            }
            other => other,
        };
        link.record_progress();
        // Store the TD of every block of the sub-chunk, in order: "stored" must stay a prefix of
        // the canonical chain, which storing the tip alone would break.
        index_canonical(shared);
        link.record_progress();
        if plan.first_chunk_reaches.is_some_and(|beats| finish < beats && sub_tip.number >= beats) {
            // The chunk beat the head it replaced: the node may rest here.
            clear_mark(&shared.factory);
        }
        debug!(target: "etc::backfill", chunk = chunks, tip = sub_tip.number, "sub-chunk written");
        chunks += 1;
        last = Some(ctrl);
        next = end + 1;
        if next > limit {
            return Ok(ended(verdict, bad, unserved, headers[limit].number, last));
        }
        // A cut leaves `limit` inside the sub-chunk that failed: a run cut short never stops here.
        #[cfg(test)]
        {
            let stops = shared.stop_after_chunks.load(Ordering::SeqCst);
            if stops > 0 && shared.stop_after_chunks.fetch_sub(1, Ordering::SeqCst) == 1 {
                return Ok(last.take().expect("set above"));
            }
        }
        if shared.stop.load(Ordering::SeqCst) {
            debug!(target: "etc::backfill", "stopping at a sub-chunk boundary; the rest of the chunk is dropped");
            return Ok(last.take().expect("set above"));
        }
    }
}

/// What a run that synced its chunk as far as `rest` reports, with its verdict: the bad block it
/// was cut below (proven, whatever else happened), else the body that never came, else `Reached`.
fn ended(
    verdict: &mut Option<VerdictKind>,
    bad: Option<Box<BlockWithParent>>,
    unserved: Option<BlockNumber>,
    rest: BlockNumber,
    last: Option<ControlFlow>,
) -> ControlFlow {
    match (bad, unserved) {
        (Some(bad_block), _) => {
            *verdict = Some(VerdictKind::Unwound { bad_block: bad_block.block.hash });
            ControlFlow::Unwind { target: rest, bad_block }
        }
        (None, Some(block)) => {
            *verdict = Some(VerdictKind::Stalled { block });
            ControlFlow::Continue { block_number: rest }
        }
        (None, None) => {
            *verdict = Some(VerdictKind::Reached);
            last.expect("a pass ran")
        }
    }
}

/// Whether the chunk may end at `keep` instead: above where the node rests and, for a chunk that
/// must beat the old head, at or past the block that does (I1).
fn may_end_at(plan: &Plan, finish: BlockNumber, keep: BlockNumber) -> bool {
    keep > finish && plan.first_chunk_reaches.is_none_or(|beats| keep >= beats)
}

/// The index in `rows` of the bad block's parent, when the bad block is one of the rows after the
/// first.
fn row_below(rows: &[SealedHeader], bad: &BlockWithParent) -> Option<usize> {
    let index = usize::try_from(bad.block.number.checked_sub(rows.first()?.number)?).ok()?;
    (rows.get(index)?.hash() == bad.block.hash).then_some(index)?.checked_sub(1)
}

/// Deletes the fork mark once its fork beat the old head or failed; a failure is only logged.
fn clear_mark<N: ProviderNodeTypes>(factory: &ProviderFactory<N>) {
    if let Err(err) = ForkMarkStore::clear(factory) {
        error!(target: "etc::backfill", %err, "failed to delete the fork mark");
    }
}

/// What the checks found: where the chunk connects, what it weighs, and whether it replaces part
/// of the database.
struct Plan {
    /// The highest database block the chunk builds on.
    attachment: BlockNumber,
    /// Index in the chunk's headers of the first one to write: the attachment's child.
    first_index: usize,
    /// Whether the attachment is below the database's tip: the pipeline has to unwind to it.
    fork: bool,
    /// The block the run must reach before the node may rest on the chunk: the first block that
    /// beats the local head when it is not the attachment's child, or for a resumed fork the
    /// mark's block. `None` for a plain extension of the local head.
    first_chunk_reaches: Option<BlockNumber>,
    /// The last block of the fork's window, run one block at a time: `first_chunk_reaches`.
    alone_to: BlockNumber,
    /// The first block of the chunk's tail, run one block at a time ([`VERIFIED_TAIL`]).
    tail_from: BlockNumber,
}

impl Plan {
    /// Whether block `number` is a sub-chunk of its own, so that its state root is checked.
    const fn alone(&self, number: BlockNumber) -> bool {
        number <= self.alone_to || number >= self.tail_from
    }

    /// Where the node rests when a pass fails with Finish at `finish`: the attachment below the
    /// block that beats the old head (I1), else `finish`.
    fn floor(&self, finish: BlockNumber) -> BlockNumber {
        if self.first_chunk_reaches.is_some_and(|beats| finish < beats) {
            self.attachment
        } else {
            finish
        }
    }
}

/// The checks of a run, with the head frozen. They write nothing.
fn plan<N>(shared: &Shared<N>, chunk: &Chunk) -> Result<Plan, Declined>
where
    N: ProviderNodeTypes<Primitives = EthPrimitives>,
{
    let tip = chunk.tip();
    let base = chunk.base();
    // Required blocks, before anything is written (the driver refuses such a chain first; this is
    // the backfill's own defence). A block in the peer's headers is the peer's (`RequiredBlock`);
    // one in the covered prefix or already in the database is the node's own
    // (`RequiredBlockLocal`).
    let first_number = chunk.headers()[0].number;
    let mut local_conflict = None;
    for (number, required, found) in shared.link.required().conflicts_in(chunk.headers()) {
        let covered = usize::try_from(number - first_number).is_ok_and(|i| i < chunk.covered());
        if covered || shared.factory.block_hash(number)? == Some(found) {
            local_conflict.get_or_insert((number, required, found));
            continue;
        }
        warn!(target: "etc::backfill", number, %required, %found, "the chunk holds another block than the one required there; declining it");
        return Err(Declined(VerdictKind::RequiredBlock { number }));
    }
    if let Some((number, required, found)) = local_conflict {
        warn!(target: "etc::backfill", number, %required, %found, "the local chain holds another block than the one required there; declining the chunk");
        return Err(Declined(VerdictKind::RequiredBlockLocal { number }));
    }
    let (db_tip, _) = checkpoints(&shared.factory)?;
    if shared.factory.block_hash(tip.number)? == Some(tip.hash()) {
        // Already in the database: the engine's view is behind.
        return Err(Declined(VerdictKind::Reached));
    }
    // The block the chunk builds on is a database block (the driver covers what the engine holds
    // only in memory), or the chunk is for a chain the database does not have.
    if shared.factory.block_hash(base.number)? != Some(base.hash) {
        return Err(Declined(VerdictKind::Unattached));
    }
    let Some(attachment) = find_attachment(chunk, &shared.factory, db_tip)? else {
        return Err(Declined(VerdictKind::Unattached));
    };
    let attachment_hash =
        shared.factory.block_hash(attachment)?.ok_or(Declined(VerdictKind::Unattached))?;
    let store = TdStore::new(shared.factory.clone());
    // The attachment's TD: the database's (the indexer may be behind after an interrupted
    // sub-chunk), else the chunk's own.
    let attachment_td = match store.header_td_or_compute(attachment_hash)? {
        Some(td) => td,
        None => chunk.td_through(attachment).ok_or(Declined(VerdictKind::LocalUnknown))?,
    };
    let Some(local) = shared.link.local_chain() else {
        return Err(Declined(VerdictKind::LocalUnknown));
    };
    let (local, local_td) = local.head_td()?;
    let Some(local_td) = local_td else { return Err(Declined(VerdictKind::LocalUnknown)) };
    // Linked from `attachment` to the target, and the top is the target, before anything is
    // unwound. A chunk the driver built cannot fail this: it is the backfill's own defence.
    let first_index = usize::try_from(attachment + 1 - chunk.headers()[0].number)
        .map_err(|_| Declined(VerdictKind::Inconsistent))?;
    let rows = &chunk.headers()[first_index..];
    let (mut td, mut below, mut number) = (attachment_td, attachment_hash, attachment);
    let mut first_hit = None;
    for header in rows {
        if header.number != number + 1 || header.parent_hash != below {
            warn!(target: "etc::backfill", number = header.number, "the chunk is not linked");
            return Err(Declined(VerdictKind::Inconsistent));
        }
        td = td.saturating_add(header.difficulty);
        if first_hit.is_none() && is_better_head((td, header.number), (local_td, local.number)) {
            first_hit = Some(header.number);
        }
        (below, number) = (header.hash(), header.number);
    }
    if below != tip.hash() {
        warn!(target: "etc::backfill", "the top of the chunk is not its target");
        return Err(Declined(VerdictKind::Inconsistent));
    }
    if !is_better_head((td, tip.number), (local_td, local.number)) {
        return Err(Declined(VerdictKind::Lighter));
    }
    let fork = attachment < db_tip;
    // A fork cut short and brought back to its base goes on under the same mark if the chunk is
    // the same fork (its first block is the mark's).
    let resumed = if fork {
        None
    } else {
        match ForkMarkStore::get(&shared.factory)? {
            Some(mark) if mark.base == attachment && mark.first == rows[0].hash() => {
                Some(mark.beats_at.min(tip.number))
            }
            _ => None,
        }
    };
    let first_chunk_reaches = if fork {
        first_hit
    } else {
        // Blocks the engine holds above the database tip are dropped when the run ends, so a chunk
        // that attaches there and starts lighter than that head must beat it in its first
        // sub-chunk, like a fork. Not a chunk that contains the local head: it extends it.
        let extends_local = local.number > attachment &&
            chunk.header(local.number).is_some_and(|header| header.hash() == local.hash());
        if extends_local {
            resumed
        } else {
            resumed.or_else(|| first_hit.filter(|hit| *hit > attachment + 1))
        }
    };
    let (alone_to, tail_from) = match shared.tail {
        None => (0, BlockNumber::MAX),
        Some(tail) => {
            // Below the last required block the next one pins the chain instead.
            let last_required = shared.link.required().as_slice().last().map(|block| block.number);
            let pinned = last_required.is_some_and(|number| number >= tip.number);
            let from = if pinned { BlockNumber::MAX } else { tip.number.saturating_sub(tail - 1) };
            (first_chunk_reaches.unwrap_or(0), from)
        }
    };
    Ok(Plan { attachment, first_index, fork, first_chunk_reaches, alone_to, tail_from })
}

/// The highest database block `a` such that the chunk's header `a + 1` has the database's hash of
/// `a` as parent, `None` when the chunk does not connect. Chains that share a block share
/// everything below it, so the matching blocks are a prefix and a binary search finds the last.
fn find_attachment(
    chunk: &Chunk,
    factory: &ProviderFactory<impl ProviderNodeTypes>,
    db_tip: BlockNumber,
) -> Result<Option<BlockNumber>, reth_provider::ProviderError> {
    let low = chunk.base().number;
    if low > db_tip {
        return Ok(None);
    }
    let connects = |number: BlockNumber| -> Result<bool, reth_provider::ProviderError> {
        let child = chunk.header(number + 1);
        let hash: Option<BlockHash> = factory.block_hash(number)?;
        Ok(matches!((child, hash), (Some(child), Some(hash)) if child.parent_hash == hash))
    };
    if !connects(low)? {
        return Ok(None);
    }
    let (mut low, mut high) = (low, db_tip.min(chunk.tip().number - 1));
    while low < high {
        let middle = low + (high - low).div_ceil(2);
        if connects(middle)? {
            low = middle;
        } else {
            high = middle - 1;
        }
    }
    Ok(Some(low))
}

/// The index in `rows` of the last header of the sub-chunk starting at `next`: itself when it is
/// [`Plan::alone`], else `chunk` headers or the end, at least the block that beats the old local
/// head and below the tail.
fn chunk_end(plan: &Plan, rows: &[SealedHeader], next: usize, chunk: u64) -> usize {
    if plan.alone(rows[next].number) {
        return next;
    }
    let last = rows.len() - 1;
    let index = |number: BlockNumber| {
        usize::try_from(number.saturating_sub(rows[0].number)).map_or(last, |i| i.min(last))
    };
    let mut end =
        usize::try_from(chunk - 1).map_or(last, |size| next.saturating_add(size).min(last));
    if let Some(beats) = plan.first_chunk_reaches {
        end = end.max(index(beats));
    }
    if plan.tail_from <= rows[last].number {
        end = end.min(index(plan.tail_from) - 1);
    }
    end
}

/// Brings the node back to the fork's base when a run (of this process or of one that crashed)
/// left it on a prefix of a fork it was unwound for that has less work than the head it replaced
/// (`Finish` below the mark's `beats_at`). It never continues the fork itself; the mark is kept
/// for a run whose chunk is the same fork and deleted when it no longer applies.
fn recover_fork<N>(
    shared: &Shared<N>,
    pipeline: &mut Pipeline<N>,
) -> Result<Option<ControlFlow>, PipelineError>
where
    N: ProviderNodeTypes<Primitives = EthPrimitives>,
{
    let Some(mark) = ForkMarkStore::get(&shared.factory)? else { return Ok(None) };
    let (headers, finish) = checkpoints(&shared.factory)?;
    let on_fork = shared.factory.block_hash(mark.base + 1)? == Some(mark.first);
    // A node at the base keeps the mark: a run whose chunk is the same fork resumes under it.
    let at_base = headers == mark.base && finish == mark.base;
    if finish >= mark.beats_at || (!on_fork && !at_base) {
        ForkMarkStore::clear(&shared.factory)?;
        return Ok(None);
    }
    if !on_fork {
        return Ok(None);
    }
    warn!(
        target: "etc::backfill",
        base = mark.base,
        finish,
        beats_at = mark.beats_at,
        "the node rests on a fork that never beat the head it replaced; unwinding to its base"
    );
    pipeline.unwind(mark.base, None)?;
    shared.link.record_progress();
    Ok(Some(ControlFlow::Continue { block_number: mark.base }))
}

/// Brings the pipeline, which unwound to `target` because of `bad_block`, to rest at `base` if
/// that is lower: the report for the engine is then an unwind to where the node is.
fn rest_on<N>(
    pipeline: &mut Pipeline<N>,
    base: BlockNumber,
    target: BlockNumber,
    bad_block: Box<BlockWithParent>,
) -> Result<ControlFlow, PipelineError>
where
    N: ProviderNodeTypes<Primitives = EthPrimitives>,
{
    let target = if target > base {
        pipeline.unwind(base, Some(bad_block.block.number))?;
        base
    } else {
        target
    };
    Ok(ControlFlow::Unwind { target, bad_block })
}

/// What a pipeline run watched by [`run_watched`] ended with.
enum Watched {
    /// The run returned.
    Done(ControlFlow),
    /// No stage checkpoint moved for the stall time: the run was dropped at its pending await.
    Stalled,
}

/// Runs the pipeline through Finish to `tip`, and gives the run up when no stage checkpoint moved
/// for `shared.stall` ([`BACKFILL_STALL`]).
///
/// Dropping the run there is safe for the database: the pipeline awaits only in a stage's
/// `execute_ready`, before it opens the read-write provider, so at the await every stage's data
/// and checkpoint have committed together; a shutdown drops a run at the same await. Only the
/// bodies downloader is left behind, which [`give_up_run`] resets.
async fn run_watched<N>(
    shared: &Shared<N>,
    pipeline: &mut Pipeline<N>,
    tip: B256,
) -> Result<Watched, PipelineError>
where
    N: ProviderNodeTypes<Primitives = EthPrimitives>,
{
    let every = (shared.stall / 10).clamp(Duration::from_millis(10), Duration::from_secs(5));
    let mut seen = stage_checkpoints(&shared.factory)?;
    let mut moved = Instant::now();
    let mut ticks = tokio::time::interval(every);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut run =
        std::pin::pin!(pipeline.run_until(StageId::Finish, Some(PipelineTarget::Sync(tip))));
    loop {
        tokio::select! {
            biased;
            ctrl = &mut run => return ctrl.map(Watched::Done),
            _ = ticks.tick() => {
                let now = stage_checkpoints(&shared.factory)?;
                if now != seen {
                    (seen, moved) = (now, Instant::now());
                } else if moved.elapsed() >= shared.stall {
                    return Ok(Watched::Stalled);
                }
            }
        }
    }
}

/// Every stage checkpoint the database holds, as the watchdog of [`run_watched`] compares them:
/// a stage's progress inside a block range (the trie's) counts as a move.
fn stage_checkpoints<N: ProviderNodeTypes>(
    factory: &ProviderFactory<N>,
) -> Result<Vec<(String, StageCheckpoint)>, reth_provider::ProviderError> {
    factory.provider()?.get_all_checkpoints()
}

/// After a run [`run_watched`] gave up: every stage is unwound to Finish, the last block the
/// pipeline did everything for, then the bodies downloader is reset ([`reset_bodies`]). `bodies`
/// is the Bodies checkpoint ([`stored_bodies`]); returns where the node rests.
async fn give_up_run<N>(
    shared: &Shared<N>,
    pipeline: &mut Pipeline<N>,
    bodies: BlockNumber,
) -> Result<BlockNumber, PipelineError>
where
    N: ProviderNodeTypes<Primitives = EthPrimitives>,
{
    let (headers, finish) = checkpoints(&shared.factory)?;
    warn!(
        target: "etc::backfill",
        headers,
        bodies,
        finish,
        stall = ?shared.stall,
        "no stage of the backfill moved; giving the run up and unwinding its headers"
    );
    drop_above(shared, pipeline, finish).await?;
    Ok(finish)
}

/// The last block the Bodies stage stored, 0 when it has no checkpoint.
fn stored_bodies<N: ProviderNodeTypes>(
    factory: &ProviderFactory<N>,
) -> Result<BlockNumber, reth_provider::ProviderError> {
    Ok(factory.get_stage_checkpoint(StageId::Bodies)?.map_or(0, |c| c.block_number))
}

/// After a run [`run_watched`] gave up: every stage is unwound to `rest`, at or below where the
/// Bodies stage stopped, then the bodies downloader is reset ([`reset_bodies`]).
async fn drop_above<N>(
    shared: &Shared<N>,
    pipeline: &mut Pipeline<N>,
    rest: BlockNumber,
) -> Result<(), PipelineError>
where
    N: ProviderNodeTypes<Primitives = EthPrimitives>,
{
    let (headers, _) = checkpoints(&shared.factory)?;
    pipeline.unwind(rest, None)?;
    shared.link.record_progress();
    reset_bodies(shared, pipeline, rest, headers).await
}

/// Leaves the Bodies stage's downloader idle and empty after a run was dropped at its await.
/// Reth's downloader runs on a task of its own and goes on with the range it had: it would keep
/// asking for the bodies of headers the unwind removed, and hand a late body to the next run's
/// Bodies stage for a header it no longer has.
///
/// Asking for the range `rest + 1 ..= headers + 1` (`headers` the Headers checkpoint before the
/// unwind), which has no header and matches neither the old range's suffix nor the range after
/// it, makes the downloader drop everything and ask for nothing. Responses already sent are
/// thrown away until none came for [`DRAIN_SETTLE`] twice in a row; a later one is not ruled
/// out, only very unlikely.
async fn reset_bodies<N>(
    shared: &Shared<N>,
    pipeline: &mut Pipeline<N>,
    rest: BlockNumber,
    headers: BlockNumber,
) -> Result<(), PipelineError>
where
    N: ProviderNodeTypes<Primitives = EthPrimitives>,
{
    let Some(index) = stage_index(pipeline, StageId::Bodies) else { return Ok(()) };
    let input = ExecInput {
        target: Some(headers.max(rest) + 1),
        checkpoint: Some(StageCheckpoint::new(rest)),
    };
    let (mut quiet, mut dropped) = (0, 0usize);
    while quiet < 2 && dropped < DRAIN_LIMIT {
        // The context is not `Send`: it must not live across the sleep below.
        let polled = {
            let mut cx = Context::from_waker(Waker::noop());
            pipeline.stage(index).poll_execute_ready(&mut cx, input)
        };
        match polled {
            Poll::Ready(Ok(())) => {
                let provider = shared.factory.database_provider_rw()?;
                let unwind = UnwindInput {
                    checkpoint: StageCheckpoint::new(rest),
                    unwind_to: rest,
                    bad_block: None,
                };
                pipeline.stage(index).unwind(&provider, unwind)?;
                provider.commit()?;
                (quiet, dropped) = (0, dropped + 1);
            }
            Poll::Ready(Err(err)) => {
                // The downloader reports a failure and clears itself.
                debug!(target: "etc::backfill", %err, "the bodies downloader failed while it was reset");
                (quiet, dropped) = (0, dropped + 1);
            }
            Poll::Pending => {
                quiet += 1;
                tokio::time::sleep(DRAIN_SETTLE).await;
            }
        }
    }
    if dropped > 0 {
        debug!(target: "etc::backfill", dropped, "threw away the bodies downloader's late responses");
    }
    if dropped >= DRAIN_LIMIT {
        warn!(target: "etc::backfill", dropped, "the bodies downloader kept answering while it was reset");
    }
    Ok(())
}

/// The index of the stage `id` in `pipeline`, looked for up to Finish, which the pipeline of every
/// run has (`run_until(Finish)` refuses one without it, and only a run that got that far is reset).
fn stage_index<N: ProviderNodeTypes>(pipeline: &mut Pipeline<N>, id: StageId) -> Option<usize> {
    let mut index = 0;
    loop {
        let found = pipeline.stage(index).id();
        if found == id {
            return Some(index);
        }
        if found == StageId::Finish {
            return None;
        }
        index += 1;
    }
}

/// Drops, at startup, a fork mark that protects nothing: the node is at or past `beats_at`, or
/// off the fork and not at its base, or at its base (the head the fork was to replace went with
/// the process). One whose fork the node rests on, below `beats_at`, is kept for [`recover_fork`].
/// A mark that does not decode is an error and stays.
pub(crate) fn drop_idle_mark<N: ProviderNodeTypes>(
    factory: &ProviderFactory<N>,
) -> Result<(), reth_provider::ProviderError> {
    let Some(mark) = ForkMarkStore::get(factory)? else { return Ok(()) };
    let (_, finish) = checkpoints(factory)?;
    let on_fork = factory.block_hash(mark.base + 1)? == Some(mark.first);
    if on_fork && finish < mark.beats_at {
        return Ok(());
    }
    ForkMarkStore::clear(factory)?;
    Ok(())
}

/// Where Reth's launch keeps the marker of a partial-trie unwind it has begun (private there:
/// `launch/common.rs`).
const PARTIAL_TRIE_UNWIND_KEY: &str = "partial_state_trie_unwind";

/// At startup, before Reth reads the head: rolls a node that rests on a prefix of a fork, below
/// the mark's `beats_at`, back to the fork's base with `unwind`. Returns whether the mark is
/// settled: gone (it protects nothing) or kept at the base for the resumed fork. `false` leaves
/// it to Reth's launch, [`drop_idle_mark`] and the first run's [`recover_fork`]. A mark that
/// cannot be read or an `unwind` that fails is an error: the launch fails with the mark kept.
pub(crate) fn settle_fork_mark<N: ProviderNodeTypes>(
    factory: &ProviderFactory<N>,
    unwind: impl FnOnce(BlockNumber) -> eyre::Result<()>,
) -> eyre::Result<bool> {
    let Some(mark) = ForkMarkStore::get(factory)? else { return Ok(true) };
    // Heals the static files, as Reth does right after; what is read below is healed state.
    let (rocksdb, static_files) = factory.check_consistency()?;
    let provider = factory.provider()?;
    let finish = provider.get_stage_checkpoint(StageId::Finish)?;
    let partial_trie = provider.get_metadata(PARTIAL_TRIE_UNWIND_KEY)?.is_some() ||
        finish
            .and_then(|checkpoint| checkpoint.finish_stage_checkpoint())
            .and_then(|finish| finish.partial_state_trie())
            .is_some();
    let pending_unwind = provider.pipeline_unwind()?.is_some();
    if rocksdb.is_some() || static_files.is_some() || pending_unwind || partial_trie {
        debug!(
            target: "etc::backfill",
            ?rocksdb, ?static_files, pending_unwind, partial_trie,
            "Reth's launch recovers first; the fork mark is left to the backfill"
        );
        return Ok(false);
    }
    let finish = finish.map_or(0, |checkpoint| checkpoint.block_number);
    drop(provider);
    // The same predicate as `drop_idle_mark` and `recover_fork`.
    if factory.block_hash(mark.base + 1)? != Some(mark.first) || finish >= mark.beats_at {
        ForkMarkStore::clear(factory)?;
        return Ok(true);
    }
    warn!(
        target: "etc::backfill",
        base = mark.base,
        finish,
        beats_at = mark.beats_at,
        "the node rests on a fork that never beat the head it replaced; unwinding to its base now"
    );
    // The mark is kept, as `recover_fork` keeps it at the base: the resumed fork runs under it.
    unwind(mark.base)?;
    Ok(true)
}

/// A pipeline of the node's own stages, without its network, for an unwind: a different stage set
/// would leave data un-unwound.
///
/// UPSTREAM SHIM (`docs/UPSTREAM_SHIMS.md`, item 10): Reth's launch builds its unwind pipeline
/// privately (`launch/common.rs`), so this composes the same one: `DefaultStages` over no-op
/// downloaders, consensus and EVM, the factory's prune modes, and `EraStage` without a source.
fn unwind_pipeline<N>(factory: &ProviderFactory<N>) -> eyre::Result<Pipeline<N>>
where
    N: ProviderNodeTypes<Primitives = EthPrimitives>,
{
    let (_tip_tx, tip_rx) = tokio::sync::watch::channel(B256::ZERO);
    let segments = factory.provider()?.prune_modes_ref().clone();
    let config = StageConfig::default();
    let stages = DefaultStages::new(
        factory.clone(),
        tip_rx,
        Arc::new(NoopConsensus::default()),
        NoopHeaderDownloader::<Header>::default(),
        NoopBodiesDownloader::<Block>::default(),
        NoopEvmConfig::<etc_evm::EtcEvmConfig>::default(),
        config.clone(),
        segments.clone(),
        None,
    )
    .builder()
    .add_before(EraStage::new(None::<EraImportSource>, config.etl), StageId::Headers);
    Ok(PipelineBuilder::default()
        .add_stages(stages)
        .build(factory.clone(), StaticFileProducer::new(factory.clone(), segments)))
}

/// The Headers and Finish checkpoints: the headers the database has, and the blocks it has
/// everything for.
fn checkpoints<N: ProviderNodeTypes>(
    factory: &ProviderFactory<N>,
) -> Result<(BlockNumber, BlockNumber), reth_provider::ProviderError> {
    let provider = factory.provider()?;
    let number = |stage| -> Result<BlockNumber, reth_provider::ProviderError> {
        Ok(provider.get_stage_checkpoint(stage)?.map_or(0, |checkpoint| checkpoint.block_number))
    };
    Ok((number(StageId::Headers)?, number(StageId::Finish)?))
}

/// An error after the database was written to: fatal to the node, as Reth's own backfill's are.
fn fatal(err: impl fmt::Display) -> PipelineError {
    PipelineError::Provider(reth_provider::ProviderError::other(std::io::Error::other(
        err.to_string(),
    )))
}

/// The rows a call of `write_headers` refused before it wrote anything: they do not extend the
/// database's tip or each other.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct HeadersRejected(String);

/// Fails with [`HeadersRejected`] unless `condition` holds.
macro_rules! reject {
    ($condition:expr, $($message:tt)+) => {
        if !$condition {
            return Err(eyre::Report::new(HeadersRejected(format!($($message)+))));
        }
    };
}

/// Writes `headers`, which must extend the local Headers-stage tip by parent hash, outside the
/// Headers stage, and moves the Headers checkpoint to the last of them (returned). `etl_dir` is
/// where the hash index is sorted. A refusal before anything was written is a [`HeadersRejected`];
/// any other error may have left the database partly written. The write order (static files
/// first, then the index and checkpoint in one transaction) makes a crash harmless
/// (`docs/architecture/sync.md`, "The backfill").
pub(crate) fn write_headers<N>(
    factory: &ProviderFactory<N>,
    headers: &[SealedHeader<Header>],
    etl_dir: &Path,
) -> eyre::Result<BlockNumber>
where
    N: ProviderNodeTypes<Primitives = EthPrimitives>,
{
    let (first, last) = match (headers.first(), headers.last()) {
        (Some(first), Some(last)) => (first, last),
        _ => return Err(eyre::Report::new(HeadersRejected("no headers to write".into()))),
    };
    reject!(first.number != 0, "the genesis header is never written");

    // The stage resumes from its checkpoint, so that is the local tip the headers must extend.
    let checkpoint = factory
        .provider()?
        .get_stage_checkpoint(StageId::Headers)?
        .unwrap_or_default()
        .block_number;
    let local_head = factory.local_tip_header(checkpoint)?;
    reject!(
        first.number == local_head.number + 1 && first.parent_hash == local_head.hash(),
        "header {} ({}) does not extend the local tip {} ({})",
        first.number,
        first.hash(),
        local_head.number,
        local_head.hash(),
    );
    for [parent, child] in headers.array_windows() {
        reject!(
            child.number == parent.number + 1 && child.parent_hash == parent.hash(),
            "header {} does not extend header {}",
            child.number,
            parent.number,
        );
    }

    std::fs::create_dir_all(etl_dir)?;
    let provider = factory.provider_rw()?;

    // Headers segment, in ascending order as the stage appends, so the writer's own ordering check
    // (`increment_block`) holds.
    let static_files = provider.static_file_provider();
    let mut writer = static_files.latest_writer(StaticFileSegment::Headers)?;
    let mut hash_collector =
        Collector::<BlockHash, BlockNumber>::new(ETL_BUFFER_BYTES, Some(etl_dir.to_path_buf()));
    for header in headers {
        writer.append_header(header.header(), &header.hash())?;
        hash_collector.insert(header.hash(), header.number)?;
    }
    // `commit` locks every segment, so the writer must be gone first (as in `era-utils`).
    drop(writer);

    // `HeaderNumbers`: upsert, since after the first sync the keys are not all above the existing
    // ones (the genesis-only `append` fast path is not mirrored).
    let mut cursor = provider.tx_ref().cursor_write::<RawTable<tables::HeaderNumbers>>()?;
    for entry in hash_collector.iter()? {
        let (hash, number) = entry?;
        cursor.upsert(
            RawKey::<BlockHash>::from_vec(hash),
            &RawValue::<BlockNumber>::from_vec(number),
        )?;
    }
    drop(cursor);

    let to = last.number;
    let total = headers.len() as u64;
    provider.save_stage_checkpoint(
        StageId::Headers,
        StageCheckpoint::new(to).with_headers_stage_checkpoint(HeadersCheckpoint {
            block_range: CheckpointBlockRange { from: checkpoint, to },
            progress: EntitiesCheckpoint { processed: checkpoint + total, total: to },
        }),
    )?;

    provider.commit()?;
    Ok(to)
}

#[cfg(any(test, feature = "test-utils"))]
impl EtcBackfill {
    /// Like [`Self::new`] for a process that launches several nodes: the link of the node being
    /// built is looked up in `registry` by its static files directory, and the ETL directory
    /// is `etl-tmp` next to it. Tests only.
    pub fn for_registry(registry: LinkRegistry) -> Self {
        Self {
            probe: BackfillProbe::default(),
            link: LinkSource::Registry(registry),
            etl_dir: None,
            chunk: WRITE_CHUNK,
            tail: Some(VERIFIED_TAIL),
            stall: BACKFILL_STALL,
            settled: false,
            fork_hold: ForkHold::default(),
        }
    }

    /// Tests: holds a fork run before its fork mark (or any run), see [`ForkHold`].
    #[must_use]
    pub fn with_fork_hold(mut self, hold: ForkHold) -> Self {
        self.fork_hold = hold;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::BlockHeader as _;
    use alloy_primitives::{B256, U256};
    use etc_consensus::test_utils::valid_chain;
    use etc_engine::test_utils::{insert_canonical, test_factory, TestFactory};
    use futures::Stream;
    use reth_config::config::EtlConfig;
    use reth_ethereum_primitives::Block;
    use reth_network_p2p::{
        bodies::{
            downloader::{BodyDownloader, BodyDownloaderResult},
            response::BlockResponse,
        },
        error::DownloadResult,
        headers::{
            downloader::{HeaderDownloader, SyncTarget},
            error::HeadersDownloaderResult,
        },
    };
    use reth_provider::{
        BlockBodyIndicesProvider, BlockHashReader, BlockNumReader, BlockReader,
        DatabaseProviderFactory, HeaderProvider, StorageSettingsCache,
    };
    use reth_stages::stages::{BodyStage, HeaderStage};
    use reth_stages_api::{
        BlockErrorKind, ExecInput, ExecOutput, Stage, StageError, UnwindInput, UnwindOutput,
    };
    use reth_stages_types::StageCheckpoint;
    use reth_storage_errors::provider::ProviderError;
    use std::{
        assert_matches, ops::RangeInclusive, pin::Pin, sync::atomic::AtomicU64, task::Waker,
    };
    use tokio::sync::watch;

    use reth_db_api::models::StorageSettings;

    /// What the stages are handed: the database provider inside the read-write handle.
    type StageProvider = <TestFactory as DatabaseProviderFactory>::ProviderRW;

    /// Headers above the genesis the test database holds.
    const N: usize = 50;

    /// Where the tests' ETL collectors spill.
    fn etl() -> PathBuf {
        std::env::temp_dir().join("etc-node-etl-tests")
    }

    /// A database with block 0 of a chain of `N + 1` valid-looking empty blocks, and the
    /// headers 1 to `N` that follow it.
    fn seeded() -> (TestFactory, Vec<SealedHeader<Header>>) {
        let factory = test_factory();
        let chain = valid_chain(None, N + 1, 13, 0);
        insert_canonical(&factory, &chain[..1]);
        (factory, chain[1..].to_vec())
    }

    fn headers_checkpoint(factory: &TestFactory) -> StageCheckpoint {
        factory.provider().unwrap().get_stage_checkpoint(StageId::Headers).unwrap().unwrap()
    }

    /// The Headers checkpoint block, 0 if none is saved.
    fn checkpoint_number(factory: &TestFactory) -> u64 {
        let checkpoint = factory.provider().unwrap().get_stage_checkpoint(StageId::Headers);
        checkpoint.unwrap().map_or(0, |c| c.block_number)
    }

    fn highest_static_header(factory: &TestFactory) -> Option<u64> {
        factory.static_file_provider().get_highest_static_file_block(StaticFileSegment::Headers)
    }

    /// A header downloader that records how often it is told to sync and never yields.
    #[derive(Debug, Default, Clone)]
    struct RecordingDownloader {
        gaps: Arc<AtomicUsize>,
        polls: Arc<AtomicUsize>,
    }

    impl Stream for RecordingDownloader {
        type Item = HeadersDownloaderResult<Vec<SealedHeader<Header>>, Header>;

        fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.polls.fetch_add(1, Ordering::SeqCst);
            Poll::Pending
        }
    }

    impl HeaderDownloader for RecordingDownloader {
        type Header = Header;

        fn update_sync_gap(&mut self, _: SealedHeader<Header>, _: SyncTarget) {
            self.gaps.fetch_add(1, Ordering::SeqCst);
        }

        fn update_local_head(&mut self, _: SealedHeader<Header>) {
            panic!("the stage must not touch the downloader");
        }

        fn update_sync_target(&mut self, _: SyncTarget) {
            panic!("the stage must not touch the downloader");
        }

        fn set_batch_size(&mut self, _: usize) {}
    }

    /// Runs the real `HeaderStage` once over `[checkpoint, tip]` the way the pipeline does:
    /// `poll_execute_ready`, then `execute` in a read-write provider that is committed.
    fn run_header_stage(
        factory: &TestFactory,
        downloader: RecordingDownloader,
        checkpoint: u64,
        tip: B256,
        target: u64,
    ) -> Poll<reth_stages_api::ExecOutput> {
        let (_tx, rx) = watch::channel(tip);
        let mut stage = HeaderStage::new(factory.clone(), downloader, rx, EtlConfig::default());
        let input =
            ExecInput { target: Some(target), checkpoint: Some(StageCheckpoint::new(checkpoint)) };
        let mut cx = Context::from_waker(Waker::noop());
        match Stage::<StageProvider>::poll_execute_ready(&mut stage, &mut cx, input) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(result) => result.unwrap(),
        }
        let provider = factory.provider_rw().unwrap();
        let output = stage.execute(&*provider, input).unwrap();
        provider.commit().unwrap();
        Poll::Ready(output)
    }

    /// (a) The provider returns what [`write_headers`] wrote, by number and by hash, and the
    /// Headers checkpoint is at the tip, for both storage layouts.
    #[test]
    fn written_headers_are_readable() {
        for settings in [StorageSettings::v1(), StorageSettings::v2()] {
            let (factory, headers) = seeded();
            factory.set_storage_settings_cache(settings);
            let tip = headers.last().unwrap();

            assert_eq!(write_headers(&factory, &headers, &etl()).unwrap(), tip.number);

            let provider = factory.provider().unwrap();
            for header in &headers {
                let hash = header.hash();
                assert_eq!(
                    provider.header_by_number(header.number).unwrap().as_ref(),
                    Some(&**header)
                );
                assert_eq!(provider.header(hash).unwrap().as_ref(), Some(&**header));
                assert_eq!(provider.block_number(hash).unwrap(), Some(header.number));
                assert_eq!(provider.block_hash(header.number).unwrap(), Some(hash));
                assert_eq!(
                    provider.sealed_header(header.number).unwrap().map(|h| h.hash()),
                    Some(hash)
                );
            }
            assert_eq!(provider.last_block_number().unwrap(), tip.number);
            assert_eq!(highest_static_header(&factory), Some(tip.number));
            assert_eq!(headers_checkpoint(&factory).block_number, tip.number);
        }
    }

    /// [`write_headers`] refuses headers that do not extend the local tip or each other, and
    /// writes nothing then.
    #[test]
    fn write_rejects_a_detached_or_broken_chain() {
        let (factory, headers) = seeded();
        // Skips header 1.
        assert!(write_headers(&factory, &headers[1..], &etl()).is_err());
        // A competing chain from the same genesis does not extend this one past its first block.
        let mut broken = headers[..3].to_vec();
        broken[2] = valid_chain(Some(&headers[2]), 1, 13, 7).remove(0);
        broken.swap(1, 2);
        assert!(write_headers(&factory, &broken, &etl()).is_err());
        assert!(write_headers(&factory, &[], &etl()).is_err());
        assert_eq!(highest_static_header(&factory), Some(0));
        assert_eq!(checkpoint_number(&factory), 0);
    }

    /// (b) With the headers written and the checkpoint at the tip, the real `HeaderStage`
    /// finishes without the downloader being told anything; without them it asks to download.
    #[test]
    fn header_stage_downloads_nothing_after_the_write() {
        let (factory, headers) = seeded();
        let tip = headers.last().unwrap().clone();

        // Control: the stage does start a download when the gap is open.
        let control = RecordingDownloader::default();
        let polled = run_header_stage(&factory, control.clone(), 0, tip.hash(), tip.number);
        assert!(polled.is_pending());
        assert_eq!(control.gaps.load(Ordering::SeqCst), 1);
        assert_eq!(control.polls.load(Ordering::SeqCst), 1);

        write_headers(&factory, &headers, &etl()).unwrap();
        let checkpoint = headers_checkpoint(&factory);
        assert_eq!(checkpoint.block_number, tip.number);

        let idle = RecordingDownloader::default();
        let Poll::Ready(output) = run_header_stage(
            &factory,
            idle.clone(),
            checkpoint.block_number,
            tip.hash(),
            tip.number,
        ) else {
            panic!("the stage asked the downloader for headers");
        };
        assert!(output.done);
        assert_eq!(output.checkpoint.block_number, tip.number);
        assert_eq!(idle.gaps.load(Ordering::SeqCst), 0);
        assert_eq!(idle.polls.load(Ordering::SeqCst), 0);
    }

    /// A body downloader that serves empty blocks for the headers in the database, as Reth's
    /// `BodiesDownloader` does for headers with empty roots. A response that reaches
    /// `withhold_from` is never served (a body nobody has); every range it is given is recorded.
    struct EmptyBodies {
        factory: TestFactory,
        range: Option<RangeInclusive<u64>>,
        control: BodiesControl,
    }

    /// What a test sees and sets of an [`EmptyBodies`].
    #[derive(Debug, Clone)]
    struct BodiesControl {
        /// The first block whose body is withheld (`u64::MAX`: none).
        withhold_from: Arc<std::sync::atomic::AtomicU64>,
        /// Every range the stage gave, in order.
        ranges: Arc<std::sync::Mutex<Vec<RangeInclusive<u64>>>>,
        /// Responses handed over before anything else, whatever the range: what Reth's task
        /// downloader has already sent for a range it was working on.
        late: Arc<std::sync::Mutex<Vec<Vec<BlockResponse<Block>>>>>,
        /// The most blocks a response holds (0: the whole range), so the Bodies stage commits
        /// part.
        lot: Arc<AtomicU64>,
        /// Whether a body is served once only, as by a source that then leaves.
        once: Arc<AtomicBool>,
        /// The hashes of the blocks whose body was served.
        served: Arc<std::sync::Mutex<std::collections::HashSet<B256>>>,
    }

    impl Default for BodiesControl {
        fn default() -> Self {
            Self {
                withhold_from: Arc::new(std::sync::atomic::AtomicU64::new(u64::MAX)),
                ranges: Arc::default(),
                late: Arc::default(),
                lot: Arc::default(),
                once: Arc::default(),
                served: Arc::default(),
            }
        }
    }

    impl BodiesControl {
        fn withhold_from(&self, number: u64) {
            self.withhold_from.store(number, Ordering::SeqCst);
        }

        fn ranges(&self) -> Vec<RangeInclusive<u64>> {
            self.ranges.lock().unwrap().clone()
        }

        fn in_lots_of(&self, blocks: u64) {
            self.lot.store(blocks, Ordering::SeqCst);
        }

        fn serve_once(&self) {
            self.once.store(true, Ordering::SeqCst);
        }
    }

    impl EmptyBodies {
        fn new(factory: TestFactory, control: BodiesControl) -> Self {
            Self { factory, range: None, control }
        }
    }

    impl Stream for EmptyBodies {
        type Item = BodyDownloaderResult<Block>;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if let Some(late) = self.control.late.lock().unwrap().pop() {
                return Poll::Ready(Some(Ok(late)));
            }
            let Some(range) = self.range.clone() else { return Poll::Pending };
            let lot = self.control.lot.load(Ordering::SeqCst);
            let end = match lot {
                0 => *range.end(),
                lot => (*range.end()).min(range.start() + lot - 1),
            };
            if end >= self.control.withhold_from.load(Ordering::SeqCst) {
                return Poll::Pending;
            }
            let provider = self.factory.provider().unwrap();
            let mut headers = Vec::new();
            for number in *range.start()..=end {
                let Some(header) = provider.sealed_header(number).unwrap() else {
                    return Poll::Pending;
                };
                assert!(header.is_empty(), "block {number} must be an empty block");
                headers.push(header);
            }
            let mut served = self.control.served.lock().unwrap();
            let once = self.control.once.load(Ordering::SeqCst);
            if once && headers.iter().any(|header| served.contains(&header.hash())) {
                return Poll::Pending;
            }
            served.extend(headers.iter().map(SealedHeader::hash));
            drop(served);
            let responses = headers.into_iter().map(BlockResponse::Empty).collect();
            self.range = None;
            Poll::Ready(Some(Ok(responses)))
        }
    }

    impl BodyDownloader for EmptyBodies {
        type Block = Block;

        fn set_download_range(&mut self, range: RangeInclusive<u64>) -> DownloadResult<()> {
            self.control.ranges.lock().unwrap().push(range.clone());
            self.range = Some(range);
            Ok(())
        }
    }

    /// (c) `BodyStage` runs over the externally written range and reaches the tip.
    #[test]
    fn body_stage_executes_over_written_headers() {
        let (factory, headers) = seeded();
        let tip = headers.last().unwrap().number;
        write_headers(&factory, &headers, &etl()).unwrap();

        let mut stage = BodyStage::new(EmptyBodies::new(factory.clone(), BodiesControl::default()));
        let mut checkpoint = StageCheckpoint::new(0);
        let mut cx = Context::from_waker(Waker::noop());
        loop {
            let input = ExecInput { target: Some(tip), checkpoint: Some(checkpoint) };
            let polled = Stage::<StageProvider>::poll_execute_ready(&mut stage, &mut cx, input);
            assert!(polled.is_ready());
            let provider = factory.provider_rw().unwrap();
            let output = stage.execute(&*provider, input).unwrap();
            provider.save_stage_checkpoint(StageId::Bodies, output.checkpoint).unwrap();
            provider.commit().unwrap();
            checkpoint = output.checkpoint;
            if output.done {
                break;
            }
        }
        assert_eq!(checkpoint.block_number, tip);

        let provider = factory.provider().unwrap();
        for header in &headers {
            let indices = provider.block_body_indices(header.number).unwrap().expect("indices");
            assert_eq!(indices.tx_count, 0);
            let block = provider.block(header.hash().into()).unwrap().expect("block by hash");
            assert_eq!(block.header, **header);
            assert!(block.body.transactions.is_empty() && block.body.ommers.is_empty());
        }
    }

    /// Crash after the static file commit and before the database commit: the headers sit in
    /// the static files above the checkpoint. `local_tip_header` (the stage's first step, and
    /// ours) prunes them and a rewrite then succeeds.
    #[test]
    fn static_headers_above_the_checkpoint_are_pruned() {
        let (factory, headers) = seeded();

        // The first half of `write_headers`: static files committed, checkpoint and index not.
        let provider = factory.provider_rw().unwrap();
        let static_files = provider.static_file_provider();
        let mut writer = static_files.latest_writer(StaticFileSegment::Headers).unwrap();
        for header in &headers {
            writer.append_header(header.header(), &header.hash()).unwrap();
        }
        drop(writer);
        provider.commit().unwrap();
        assert_eq!(highest_static_header(&factory), Some(N as u64));
        assert_eq!(checkpoint_number(&factory), 0);
        // The hash index is empty above genesis, so a hash lookup does not see them.
        assert_eq!(factory.provider().unwrap().block_number(headers[0].hash()).unwrap(), None);

        let local = factory.local_tip_header(0).unwrap();
        assert_eq!(local.number, 0);
        assert_eq!(highest_static_header(&factory), Some(0));

        assert_eq!(write_headers(&factory, &headers, &etl()).unwrap(), N as u64);
        assert_eq!(headers_checkpoint(&factory).block_number, N as u64);
    }

    /// The opposite order (checkpoint committed, static files not) is unrecoverable by the
    /// stage: it reports missing headers. This is why the static files are committed first.
    #[test]
    fn checkpoint_ahead_of_static_files_is_an_error() {
        let (factory, headers) = seeded();
        write_headers(&factory, &headers, &etl()).unwrap();

        // Drop the last headers from the static files only.
        let provider = factory.provider_rw().unwrap();
        let static_files = provider.static_file_provider();
        let mut writer = static_files.latest_writer(StaticFileSegment::Headers).unwrap();
        writer.prune_headers(5).unwrap();
        writer.commit().unwrap();
        drop(writer);
        drop(provider);

        assert_matches!(factory.local_tip_header(N as u64), Err(ProviderError::HeaderNotFound(_)));
    }

    /// The headers a failed or unwound run leaves in `HeaderNumbers` are removed by the stage's
    /// own unwind, which therefore works on externally written headers too.
    #[test]
    fn header_stage_unwinds_externally_written_headers() {
        let (factory, headers) = seeded();
        write_headers(&factory, &headers, &etl()).unwrap();

        let (_tx, rx) = watch::channel(B256::ZERO);
        let downloader = RecordingDownloader::default();
        let mut stage = HeaderStage::new(factory.clone(), downloader, rx, EtlConfig::default());
        let unwind_to = 20;
        let provider = factory.provider_rw().unwrap();
        let output = stage
            .unwind(
                &*provider,
                reth_stages_api::UnwindInput {
                    checkpoint: headers_checkpoint(&factory),
                    unwind_to,
                    bad_block: None,
                },
            )
            .unwrap();
        provider.commit().unwrap();
        assert_eq!(output.checkpoint.block_number, unwind_to);
        assert_eq!(highest_static_header(&factory), Some(unwind_to));
        let provider = factory.provider().unwrap();
        for header in &headers {
            let expected = (header.number <= unwind_to).then_some(header.number);
            assert_eq!(provider.block_number(header.hash()).unwrap(), expected);
        }
    }

    // ---- the backfill over a chunk, with the real Headers and Bodies stages
    // ----------------------

    use crate::{
        driver::is_better_head,
        link::{pair, ChunkBase, DriverEnd, LocalChain, Verdict},
        test_utils::{total_difficulty, FAST_BLOCK_TIME},
    };
    use alloy_eips::BlockNumHash;
    use etc_consensus::{test_utils::STEADY_BLOCK_TIME, RequiredBlocks};
    use etc_engine::test_utils::test_store;
    use reth_provider::test_utils::MockNodeTypesWithDB;
    use reth_prune::PruneModes;
    use reth_stages::stages::FinishStage;
    use reth_static_file::StaticFileProducer;

    /// The local chain of a test node: the database's own head, as the driver's provider would
    /// report it without any block in memory.
    #[derive(Debug)]
    struct DatabaseChain(TestFactory);

    impl LocalChain for DatabaseChain {
        fn head_td(&self) -> reth_provider::ProviderResult<(SealedHeader, Option<U256>)> {
            let number = self.0.best_block_number()?;
            let head = self.0.sealed_header(number)?.expect("the head is in the database");
            let td = TdStore::new(self.0.clone()).header_td_or_compute(head.hash())?;
            Ok((head, td))
        }
    }

    /// A local chain that reports `head` with total difficulty `td` whatever the database holds:
    /// the engine's in-memory blocks, or a head that grew.
    #[derive(Debug)]
    struct FixedChain(SealedHeader, Option<U256>);

    impl LocalChain for FixedChain {
        fn head_td(&self) -> reth_provider::ProviderResult<(SealedHeader, Option<U256>)> {
            Ok((self.0.clone(), self.1))
        }
    }

    /// A stage that runs in batches of `batch` blocks, committing a checkpoint after each (as the
    /// Execution stage does), and reports an invalid block when a batch holds the block whose
    /// hash is in `fail`: a block a peer made up, which only a stage can tell is bad.
    struct FailingStage {
        factory: TestFactory,
        fail: Arc<std::sync::Mutex<Option<B256>>>,
        batch: Arc<AtomicU64>,
        /// Whether the stage reports the last block of the batch instead, as the Merkle stage
        /// reports the end of its range for a wrong state root.
        at_end: Arc<AtomicBool>,
        /// Whether the stage looks at the last block of the batch only, as the Merkle stage checks
        /// the state root of the end of its range only.
        only_end: Arc<AtomicBool>,
        /// Whether the stage refuses to be unwound, as a pruned one does.
        refuse_unwind: Arc<AtomicBool>,
        /// Whether the stage never gets ready to execute, after every body was stored.
        hang: Arc<AtomicBool>,
    }

    impl<Provider> Stage<Provider> for FailingStage {
        fn id(&self) -> StageId {
            StageId::Other("Failing")
        }

        fn poll_execute_ready(
            &mut self,
            _cx: &mut Context<'_>,
            _input: ExecInput,
        ) -> Poll<Result<(), StageError>> {
            if self.hang.load(Ordering::SeqCst) {
                return Poll::Pending;
            }
            Poll::Ready(Ok(()))
        }

        fn execute(
            &mut self,
            _provider: &Provider,
            input: ExecInput,
        ) -> Result<ExecOutput, StageError> {
            let target = input.target();
            let from = input.next_block();
            if from > target {
                return Ok(ExecOutput { checkpoint: input.checkpoint(), done: true });
            }
            let to = target.min(from.saturating_add(self.batch.load(Ordering::SeqCst) - 1));
            let bad = *self.fail.lock().unwrap();
            let only_end = self.only_end.load(Ordering::SeqCst);
            for number in from..=to {
                let hash = self.factory.block_hash(number).unwrap().expect("a header");
                if Some(hash) == bad && (!only_end || number == to) {
                    let number = if self.at_end.load(Ordering::SeqCst) { to } else { number };
                    let hash = self.factory.block_hash(number).unwrap().expect("a header");
                    let parent = self.factory.block_hash(number - 1).unwrap().unwrap_or_default();
                    return Err(StageError::Block {
                        block: Box::new(alloy_eips::eip1898::BlockWithParent {
                            parent,
                            block: BlockNumHash { number, hash },
                        }),
                        error: BlockErrorKind::Validation(reth_consensus::ConsensusError::other(
                            std::io::Error::other("an invalid block"),
                        )),
                    });
                }
            }
            Ok(ExecOutput { checkpoint: StageCheckpoint::new(to), done: to == target })
        }

        fn unwind(
            &mut self,
            _provider: &Provider,
            input: UnwindInput,
        ) -> Result<UnwindOutput, StageError> {
            Ok(UnwindOutput { checkpoint: StageCheckpoint::new(input.unwind_to) })
        }

        fn validate_unwind(
            &mut self,
            _provider: &Provider,
            _input: UnwindInput,
        ) -> Result<(), StageError> {
            if self.refuse_unwind.load(Ordering::SeqCst) {
                return Err(StageError::Fatal(Box::new(std::io::Error::other("pruned history"))));
            }
            Ok(())
        }
    }

    /// A node with a database holding `canonical` and a pipeline of the real Headers and Bodies
    /// stages (with a recording downloader), a stage that can fail a block ([`FailingStage`],
    /// two blocks a batch) and the Finish stage. No Execution stage: the blocks are empty.
    struct Node {
        factory: TestFactory,
        downloader: RecordingDownloader,
        link: DriverEnd,
        shared: Shared<MockNodeTypesWithDB>,
        pipeline: Pipeline<MockNodeTypesWithDB>,
        canonical: Vec<SealedHeader>,
        /// The hash of the block [`FailingStage`] reports as invalid, if any.
        fail: Arc<std::sync::Mutex<Option<B256>>>,
        /// Whether the unwind is refused, see [`FailingStage`].
        refuse_unwind: Arc<AtomicBool>,
        /// The blocks of a batch of [`FailingStage`] (two).
        batch: Arc<AtomicU64>,
        /// Whether [`FailingStage`] reports the end of its batch.
        at_end: Arc<AtomicBool>,
        /// Whether [`FailingStage`] looks at the end of its batch only.
        only_end: Arc<AtomicBool>,
        /// Whether [`FailingStage`] never gets ready.
        hang: Arc<AtomicBool>,
        /// The Bodies stage's downloader, see [`EmptyBodies`].
        bodies: BodiesControl,
    }

    /// The base of a chunk of `rows`' chain that builds on `parent`, the block with `td`.
    fn base_of(parent: &SealedHeader, td: U256) -> ChunkBase {
        ChunkBase { number: parent.number, hash: parent.hash(), td }
    }

    impl Node {
        /// A node whose database holds `canonical`: the genesis block inserted, the rest synced
        /// by the backfill itself, so that every stage's data is as a real sync leaves it.
        async fn new(canonical: Vec<SealedHeader>) -> Self {
            let mut node = Self::bare(canonical.clone());
            if canonical.len() > 1 {
                node.hand_over_above(0, &canonical[1..]);
                node.sync(canonical.last().unwrap().hash()).await.unwrap();
                TdStore::new(node.factory.clone()).index_canonical(u64::MAX).unwrap();
                node.downloader.gaps.store(0, Ordering::SeqCst);
            }
            node
        }

        fn bare(canonical: Vec<SealedHeader>) -> Self {
            let (factory, store) = test_store();
            insert_canonical(&factory, &canonical[..1]);
            store.index_canonical(u64::MAX).unwrap();
            let downloader = RecordingDownloader::default();
            let (tip, rx) = watch::channel(B256::ZERO);
            let fail = Arc::new(std::sync::Mutex::new(None));
            let refuse_unwind = Arc::new(AtomicBool::new(false));
            let batch = Arc::new(AtomicU64::new(2));
            let at_end = Arc::new(AtomicBool::new(false));
            let only_end = Arc::new(AtomicBool::new(false));
            let hang = Arc::new(AtomicBool::new(false));
            let bodies = BodiesControl::default();
            let pipeline = Pipeline::<MockNodeTypesWithDB>::builder()
                .add_stage(HeaderStage::new(
                    factory.clone(),
                    downloader.clone(),
                    rx,
                    EtlConfig::default(),
                ))
                .add_stage(BodyStage::new(EmptyBodies::new(factory.clone(), bodies.clone())))
                .add_stage(FailingStage {
                    factory: factory.clone(),
                    fail: fail.clone(),
                    batch: batch.clone(),
                    at_end: at_end.clone(),
                    only_end: only_end.clone(),
                    refuse_unwind: refuse_unwind.clone(),
                    hang: hang.clone(),
                })
                .add_stage(FinishStage::default())
                .with_tip_sender(tip)
                .build(
                    factory.clone(),
                    StaticFileProducer::new(factory.clone(), PruneModes::default()),
                );
            let (link, backfill) = pair(RequiredBlocks::none());
            link.register_local_chain(Arc::new(DatabaseChain(factory.clone()))).unwrap();
            let shared = Shared {
                factory: factory.clone(),
                runtime: Runtime::test(),
                link: backfill,
                etl_dir: etl(),
                chunk: 5,
                tail: None,
                stall: BACKFILL_STALL,
                stop: AtomicBool::new(false),
                stop_after_chunks: AtomicUsize::new(0),
                fork_hold: ForkHold::default(),
            };
            Self {
                factory,
                downloader,
                link,
                shared,
                pipeline,
                canonical,
                fail,
                refuse_unwind,
                batch,
                at_end,
                only_end,
                hang,
                bodies,
            }
        }

        /// Hands the driver's chunk over: `rows` (ascending) for their last header, building on
        /// the canonical block `attached_at`, which is the chunk's base, with the total
        /// difficulty of the canonical chain up to it.
        fn hand_over(&self, attached_at: usize, rows: &[SealedHeader]) {
            let parent = &self.canonical[attached_at];
            let base = base_of(parent, total_difficulty(&self.canonical[..=attached_at]));
            self.link
                .offer_chunk(Chunk::new(base, rows.to_vec()).unwrap())
                .expect("the slot is empty");
        }

        /// Like [`Self::hand_over`], for a base that may also be a block an earlier chunk wrote,
        /// above the chain the node was built from.
        fn hand_over_above(&self, attached_at: usize, rows: &[SealedHeader]) {
            let base = match self.canonical.get(attached_at) {
                Some(parent) => base_of(parent, total_difficulty(&self.canonical[..=attached_at])),
                None => {
                    // A base above the canonical chain the node was built from: a block an
                    // earlier chunk wrote.
                    let number = attached_at as u64;
                    let hash = self.factory.block_hash(number).unwrap().expect("a written block");
                    let td = self.td_of(hash).expect("indexed");
                    ChunkBase { number, hash, td }
                }
            };
            self.link
                .offer_chunk(Chunk::new(base, rows.to_vec()).unwrap())
                .expect("the slot is empty");
        }

        /// Hands over `rows` on `base`, for a base that is not on `canonical`.
        fn hand_over_on(&self, base: ChunkBase, rows: &[SealedHeader]) {
            self.link
                .offer_chunk(Chunk::new(base, rows.to_vec()).unwrap())
                .expect("the slot is empty");
        }

        async fn sync(&mut self, head: B256) -> Result<ControlFlow, PipelineError> {
            let active = self.shared.link.begin(PipelineTarget::Sync(head));
            run_sync(&self.shared, &mut self.pipeline, active).await
        }

        fn hash_at(&self, number: u64) -> Option<B256> {
            self.factory.block_hash(number).unwrap()
        }

        fn td_of(&self, hash: B256) -> Option<U256> {
            TdStore::new(self.factory.clone()).header_td(hash).unwrap()
        }

        /// What a run that does nothing must leave alone.
        fn snapshot(&self) -> (u64, u64, Option<u64>, Option<B256>) {
            let (headers, finish) = checkpoints(&self.factory).unwrap();
            (headers, finish, highest_static_header(&self.factory), self.link.chunk_tip())
        }

        /// Makes the link report the local head `head` with total difficulty `td`, as the driver
        /// would for blocks only the engine holds.
        fn local_head(&mut self, head: SealedHeader, td: Option<U256>) {
            let (link, backfill) = pair(self.link.required());
            link.register_local_chain(Arc::new(FixedChain(head, td))).unwrap();
            self.shared.link = backfill;
            self.link = link;
        }
    }

    /// The chain a sync to `rows.last()` should leave: every block in the database with the
    /// header of the chain, bodies and all, and nothing left in the link.
    fn assert_synced(node: &Node, rows: &[SealedHeader]) {
        for row in rows {
            assert_eq!(node.hash_at(row.number), Some(row.hash()), "block {}", row.number);
        }
        let top = rows.last().unwrap();
        assert_eq!(checkpoints(&node.factory).unwrap(), (top.number, top.number));
        assert_eq!(node.link.chunk_tip(), None);
    }

    #[tokio::test]
    async fn a_chunk_extension_is_written_in_sub_chunks_and_the_headers_stage_downloads_nothing() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 18, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().clone();
        let mut node = Node::new(canonical).await;
        node.hand_over(2, &far);
        let mut verdicts = node.link.subscribe();

        let result = node.sync(head.hash()).await.unwrap();

        assert_matches!(result, ControlFlow::Continue { block_number } if block_number == 20);
        assert_synced(&node, &far);
        // The real Headers stage was never asked to download anything, in any sub-chunk.
        assert_eq!(node.downloader.gaps.load(Ordering::SeqCst), 0);
        assert_eq!(node.downloader.polls.load(Ordering::SeqCst), 0);
        // Sub-chunks of five: every block of every sub-chunk has its total difficulty before the
        // indexer has run, so that the blocks with a stored total difficulty stay a prefix of the
        // canonical chain (the indexer resumes by a binary search that assumes it).
        let td_at = |number: u64| {
            let hash = far.iter().find(|row| row.number == number).unwrap().hash();
            node.td_of(hash)
        };
        let expected = |number: u64| {
            total_difficulty(&node.canonical) + total_difficulty(&far[..=(number as usize - 3)])
        };
        for number in 3..=20 {
            assert_eq!(td_at(number), Some(expected(number)), "block {number}");
        }
        assert!(node.link.progress() >= 4 * 3);
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head.hash(), kind: VerdictKind::Reached }
        );
        assert!(!node.link.is_active());
    }

    /// Runs a sync that must decline: nothing in the database changes, the result is
    /// `NoProgress` without a block, and the driver is told why.
    async fn assert_declined(node: &mut Node, head: B256, kind: VerdictKind) {
        let before = node.snapshot();
        let mut verdicts = node.link.subscribe();
        let result = node.sync(head).await.unwrap();
        assert_matches!(result, ControlFlow::NoProgress { block_number: None });
        let (headers, finish, statics, _) = node.snapshot();
        assert_eq!(
            (headers, finish, statics),
            (before.0, before.1, before.2),
            "the run touched the node"
        );
        assert_eq!(verdicts.recv().await.unwrap(), Verdict { target: head, kind });
        assert_eq!(node.downloader.gaps.load(Ordering::SeqCst), 0);
        assert!(!node.link.is_active());
    }

    #[tokio::test]
    async fn a_target_with_no_chunk_declines_without_touching_anything() {
        let canonical = valid_chain(None, 6, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 12, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();

        // Nothing handed over at all.
        let mut node = Node::new(canonical.clone()).await;
        assert_declined(&mut node, head, VerdictKind::NoChunk).await;
        // A chunk for another tip: declined, and the chunk is not the run's to take, it stays.
        node.hand_over(5, &far[..6]);
        let other = far[5].hash();
        assert_declined(&mut node, head, VerdictKind::NoChunk).await;
        assert_eq!(node.link.chunk_tip(), Some(other));
        // And once the target's own chunk is there it is taken, and the other one is untouched.
        node.link.drop_chunk();
        node.hand_over(5, &far);
        let result = node.sync(head).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { block_number: 17 });
        assert_synced(&node, &far);
    }

    #[tokio::test]
    async fn the_chunk_is_moved_out_of_the_link_when_the_run_takes_it() {
        let canonical = valid_chain(None, 6, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 12, STEADY_BLOCK_TIME, 0);
        let other = valid_chain(canonical.last(), 7, STEADY_BLOCK_TIME, 3);
        let mut node = Node::new(canonical).await;
        node.hand_over(5, &far);
        assert_eq!(node.link.chunk_tip(), Some(far.last().unwrap().hash()));

        // A chunk the run declines is gone all the same: ownership moved to the run.
        let mut lighter = Node::bare(node.canonical.clone());
        lighter.hand_over(5, &far);
        assert_declined(&mut lighter, far.last().unwrap().hash(), VerdictKind::Unattached).await;
        assert_eq!(lighter.link.chunk_tip(), None);

        // A later offer for another tip, after the run, is untouched by a verdict for the first.
        let result = node.sync(far.last().unwrap().hash()).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { block_number: 17 });
        node.hand_over(5, &other);
        assert_eq!(node.link.chunk_tip(), Some(other.last().unwrap().hash()));
    }

    #[tokio::test]
    async fn a_gap_or_a_chain_the_database_does_not_have_declines() {
        let canonical = valid_chain(None, 6, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 12, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();

        // A gap: the chunk starts above the database's tip. (Its base is block 10, the database
        // stops at 5.)
        let mut node = Node::new(canonical.clone()).await;
        let base = base_of(&far[4], total_difficulty(&canonical) + total_difficulty(&far[..5]));
        node.hand_over_on(base, &far[5..]);
        assert_declined(&mut node, head, VerdictKind::Unattached).await;

        // A stale chunk: it builds on a block the database does not have (another chain's block
        // 5 stands in for the attachment).
        let elsewhere = valid_chain(None, 6, STEADY_BLOCK_TIME, 9);
        let stale = valid_chain(elsewhere.last(), 8, STEADY_BLOCK_TIME, 9);
        let mut node = Node::new(canonical).await;
        node.canonical = elsewhere;
        node.hand_over(5, &stale);
        assert_declined(&mut node, stale.last().unwrap().hash(), VerdictKind::Unattached).await;
    }

    #[tokio::test]
    async fn a_chunk_that_holds_an_excluded_block_declines_and_writes_nothing() {
        let canonical = valid_chain(None, 6, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 12, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();
        let required = |hash: B256| {
            etc_consensus::RequiredBlocks::new([alloy_eips::BlockNumHash::new(far[3].number, hash)])
                .unwrap()
        };

        // Another block is required at the number of the chunk's fourth header: the
        // run declines before it touches anything, and says why.
        let mut node = Node::new(canonical.clone()).await;
        node.link.replace_required(required(B256::repeat_byte(0xaa)));
        node.hand_over(5, &far);
        assert_declined(&mut node, head, VerdictKind::RequiredBlock { number: far[3].number })
            .await;

        // Control: the required block is the chunk's own, and the same chunk is written.
        let mut node = Node::new(canonical).await;
        node.link.replace_required(required(far[3].hash()));
        node.hand_over(5, &far);
        let result = node.sync(head).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { .. });
        assert_synced(&node, &far);
    }

    #[tokio::test]
    async fn a_chain_that_no_longer_beats_the_local_head_declines() {
        let canonical = valid_chain(None, 6, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 12, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();
        let mut node = Node::new(canonical).await;
        node.hand_over(5, &far);
        // The local head, which the driver reports (the engine's in-memory blocks included), is
        // heavier than the chunk by now.
        let heavy_td = total_difficulty(&node.canonical) + total_difficulty(&far) + U256::from(1);
        let head_5 = node.canonical[5].clone();
        node.local_head(head_5.clone(), Some(heavy_td));
        node.hand_over(5, &far);
        assert_declined(&mut node, head, VerdictKind::Lighter).await;

        // And with the total difficulty of the local head unknown.
        node.local_head(head_5, None);
        node.hand_over(5, &far);
        assert_declined(&mut node, head, VerdictKind::LocalUnknown).await;

        // And before the driver has registered anything.
        let (link, backfill) = pair(node.link.required());
        node.shared.link = backfill;
        node.link = link;
        node.hand_over(5, &far);
        assert_declined(&mut node, head, VerdictKind::LocalUnknown).await;
    }

    #[tokio::test]
    async fn a_heavier_fork_unwinds_to_its_attachment_and_its_first_chunk_beats_the_old_head() {
        // The database has ten blocks of rising difficulty; a fork leaves after block 5 and
        // outgrows them. With sub-chunks of two, a first sub-chunk of two blocks would leave the
        // database on a chain lighter than the one it had.
        let canonical = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(canonical.get(5), 12, FAST_BLOCK_TIME, 1);
        let head = fork.last().unwrap().clone();
        let mut node = Node::new(canonical).await;
        node.shared.chunk = 2;
        node.hand_over(5, &fork);
        let old_td = total_difficulty(&node.canonical);
        // The first fork block whose accumulated total difficulty beats the old head.
        let base = total_difficulty(&node.canonical[..=5]);
        let beating = fork
            .iter()
            .scan(base, |td, row| {
                *td += row.difficulty;
                Some((row.number, *td))
            })
            .find(|(number, td)| is_better_head((*td, *number), (old_td, 9)))
            .unwrap()
            .0;
        assert!(beating > 8, "the test needs the first sub-chunk to have to be extended");

        // The run stops after its first sub-chunk, as a shutdown would: the first sub-chunk ended
        // at the block that beats the old head, not at block 8, so the database never holds a
        // chain lighter than the one it had once the unwind is over.
        node.shared.stop_after_chunks.store(1, Ordering::SeqCst);
        let first = node.sync(head.hash()).await.unwrap();
        assert_matches!(
            first,
            ControlFlow::Continue { block_number } if block_number == beating,
            "the first sub-chunk did not end at {beating}: {first:?}",
        );
        assert_eq!(checkpoints(&node.factory).unwrap(), (beating, beating));
        // The mark protects the window: it is deleted once the fork beat the old head.
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        // The rest of the chunk was dropped with the run (a restart loses at most the chunk).
        assert_eq!(node.link.chunk_tip(), None);
        assert_declined(&mut node, head.hash(), VerdictKind::NoChunk).await;

        // The driver resolves the claim again from the persisted head and hands over what is
        // left: a chunk on the fork's block `beating`.
        let rest = &fork[(beating - 5) as usize..];
        let below = &fork[(beating - 6) as usize];
        let done = (beating - 5) as usize;
        let td = total_difficulty(&node.canonical[..=5]) + total_difficulty(&fork[..done]);
        node.hand_over_on(base_of(below, td), rest);
        let result = node.sync(head.hash()).await.unwrap();

        assert_matches!(
            result,
            ControlFlow::Continue { block_number } if block_number == head.number
        );
        assert_synced(&node, &fork);
        assert_eq!(node.downloader.gaps.load(Ordering::SeqCst), 0);
        // Block 5 and below are the old chain's, everything above is the fork's.
        assert_eq!(node.hash_at(5), Some(node.canonical[5].hash()));
        assert!(node.link.progress() >= 3);
    }

    #[tokio::test]
    async fn a_chunk_that_replaces_blocks_only_the_engine_holds_obeys_the_first_chunk_rule() {
        // The database has blocks 0 to 5; the engine holds the old chain's blocks 6 to 9 in memory.
        // A chunk attaches at the database's tip and replaces them, but the engine drops its
        // in-memory blocks when the run ends, so the chunk must beat the old head in its first
        // sub-chunk.
        let old = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(old.get(5), 12, FAST_BLOCK_TIME, 1);
        let head = fork.last().unwrap().clone();
        let old_td = total_difficulty(&old);
        let base_td = total_difficulty(&old[..=5]);
        let beating = fork
            .iter()
            .scan(base_td, |td, row| {
                *td += row.difficulty;
                Some((row.number, *td))
            })
            .find(|(number, td)| is_better_head((*td, *number), (old_td, 9)))
            .unwrap()
            .0;
        assert!(beating > 8, "the test needs the first sub-chunk to have to be extended");

        let mut node = Node::new(old[..6].to_vec()).await;
        node.shared.chunk = 2;
        node.local_head(old[9].clone(), Some(old_td));
        node.hand_over(5, &fork);
        node.shared.stop_after_chunks.store(1, Ordering::SeqCst);

        let first = node.sync(head.hash()).await.unwrap();

        assert_matches!(
            first,
            ControlFlow::Continue { block_number } if block_number == beating,
            "the first sub-chunk did not reach the block that beats the old head: {first:?}",
        );
        assert_eq!(checkpoints(&node.factory).unwrap(), (beating, beating));

        // And when a block of that first sub-chunk is bad, the node rests on the chunk's base,
        // not on a prefix that weighs less than what the engine had.
        let mut node = Node::new(old[..6].to_vec()).await;
        node.shared.chunk = 2;
        node.local_head(old[9].clone(), Some(old_td));
        node.hand_over(5, &fork);
        let bad = fork.iter().find(|row| row.number == beating - 1).unwrap().clone();
        *node.fail.lock().unwrap() = Some(bad.hash());
        let result = node.sync(head.hash()).await.expect("the node ended");
        let ControlFlow::Unwind { target, bad_block } = result else { panic!("not an unwind") };
        assert_eq!((target, bad_block.block.hash), (5, bad.hash()));
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
    }

    #[tokio::test]
    async fn a_run_that_stops_between_sub_chunks_drops_the_rest_and_the_next_declines() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 18, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();
        let mut node = Node::new(canonical).await;
        node.hand_over(2, &far);
        node.shared.stop_after_chunks.store(2, Ordering::SeqCst);

        let first = node.sync(head).await.unwrap();

        assert_matches!(first, ControlFlow::Continue { block_number } if block_number == 12);
        assert_eq!(checkpoints(&node.factory).unwrap(), (12, 12));
        // Half way: what was written is consistent, and the rest of the chunk is gone.
        assert_eq!(node.link.chunk_tip(), None);
        assert_declined(&mut node, head, VerdictKind::NoChunk).await;

        // The driver, which resolves the claim again from the persisted head, hands over the rest.
        let rest = &far[10..];
        let below = &far[9];
        let td = total_difficulty(&node.canonical) + total_difficulty(&far[..10]);
        node.hand_over_on(base_of(below, td), rest);
        let second = node.sync(head).await.unwrap();

        assert_matches!(second, ControlFlow::Continue { block_number } if block_number == 20);
        assert_synced(&node, &far);
        assert_eq!(node.downloader.gaps.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_chunk_whose_headers_were_written_but_not_run_is_finished_first() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 18, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();
        let mut node = Node::new(canonical).await;
        node.hand_over(2, &far);
        // A crash between `write_headers` and the pipeline run of the first sub-chunk.
        write_headers(&node.factory, &far[..5], &etl()).unwrap();
        assert_eq!(checkpoints(&node.factory).unwrap(), (7, 2));

        let result = node.sync(head).await.unwrap();

        // The chunk handed over overlaps what the database has: it attaches at the highest block
        // both have, and only the rest is written.
        assert_matches!(result, ControlFlow::Continue { block_number } if block_number == 20);
        assert_synced(&node, &far);
        assert_eq!(node.downloader.gaps.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn an_interrupted_chunk_is_finished_even_when_the_target_has_no_chunk() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 8, STEADY_BLOCK_TIME, 0);
        let mut node = Node::new(canonical).await;
        write_headers(&node.factory, &far[..5], &etl()).unwrap();
        let mut verdicts = node.link.subscribe();

        // What was done is reported as progress (the engine resets its in-memory state to the
        // database), and the target, which has no chunk, is declined.
        let result = node.sync(B256::repeat_byte(7)).await.unwrap();

        assert_matches!(result, ControlFlow::Continue { block_number } if block_number == 7);
        assert_eq!(checkpoints(&node.factory).unwrap(), (7, 7));
        assert_eq!(verdicts.recv().await.unwrap().kind, VerdictKind::NoChunk);
    }

    #[tokio::test]
    async fn a_crash_between_the_unwind_and_the_first_chunk_recovers_on_the_next_start() {
        let canonical = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(canonical.get(5), 12, FAST_BLOCK_TIME, 1);
        let head = fork.last().unwrap().hash();
        let mut node = Node::new(canonical).await;
        node.hand_over(5, &fork);
        // The unwind ran, the first chunk never did: the database is at block 5, lighter than
        // before (the window the module documentation accepts).
        node.pipeline.unwind(5, None).unwrap();
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));

        let result = node.sync(head).await.unwrap();

        assert_matches!(result, ControlFlow::Continue { block_number } if block_number == 17);
        assert_synced(&node, &fork);
    }

    #[tokio::test]
    async fn the_backfill_runs_as_the_engine_drives_it() {
        use futures::future::poll_fn;
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 18, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().clone();
        let node = Node::new(canonical).await;
        node.hand_over(2, &far);
        let Node { shared, pipeline, link, .. } = node;
        let mut backfill = EtcBackfillSync::<MockNodeTypesWithDB> {
            shared: Arc::new(shared),
            state: State::Idle(Some(Box::new(pipeline))),
            pending: None,
            probe: BackfillProbe::default(),
        };
        let probe = backfill.probe.clone();

        // Nothing happens until the engine asks; updates are ignored.
        backfill.on_action(BackfillAction::UpdateTarget(head.hash()));
        assert!(!link.is_active());
        backfill.on_action(BackfillAction::Start(PipelineTarget::Sync(head.hash())));
        assert!(link.is_active());

        // `Started` first, then `Finished` with the result of the run.
        let started = poll_fn(|cx| backfill.poll(cx)).await;
        assert_matches!(
            started,
            BackfillEvent::Started(PipelineTarget::Sync(hash)) if hash == head.hash()
        );
        let finished = poll_fn(|cx| backfill.poll(cx)).await;
        assert_matches!(
            finished,
            BackfillEvent::Finished(Ok(ControlFlow::Continue { block_number }))
                if block_number == 20
        );
        assert!(!link.is_active());
        assert_eq!((probe.starts(), probe.finishes()), (1, 1));
    }

    #[tokio::test]
    async fn a_run_dropped_by_the_shutdown_is_not_reported_to_the_engine() {
        use futures::future::poll_fn;
        // A run waits at a stage; the shutdown drops its task. `TaskDropped` would end the engine
        // before it is told to terminate, so the backfill stays pending instead.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 5, STEADY_BLOCK_TIME, 0);
        let node = Node::new(canonical).await;
        node.hand_over(2, &far);
        node.hang.store(true, Ordering::SeqCst);
        let Node { shared, pipeline, .. } = node;
        let mut backfill = EtcBackfillSync::<MockNodeTypesWithDB> {
            shared: Arc::new(shared),
            state: State::Idle(Some(Box::new(pipeline))),
            pending: None,
            probe: BackfillProbe::default(),
        };
        let head = far.last().unwrap().hash();
        backfill.on_action(BackfillAction::Start(PipelineTarget::Sync(head)));
        assert_matches!(poll_fn(|cx| backfill.poll(cx)).await, BackfillEvent::Started(_));

        assert!(backfill.shared.runtime.graceful_shutdown_with_timeout(Duration::from_secs(10)));
        let stopped = async {
            while !matches!(backfill.state, State::Stopped) {
                let event = poll_fn(|cx| Poll::Ready(backfill.poll(cx))).await;
                assert_matches!(event, Poll::Pending, "the engine heard of the dropped run");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(30), stopped).await.expect("the task is dropped");
        assert_matches!(poll_fn(|cx| Poll::Ready(backfill.poll(cx))).await, Poll::Pending);
    }

    #[tokio::test]
    async fn the_verdict_is_published_before_the_engine_hears_the_run_finished() {
        use futures::future::poll_fn;
        // A run that declines (no chunk for its target): its verdict is in the channel, and the
        // flag is down, by the time `Finished` is polled, so the driver gives the target up
        // before its next tick sends the same update again.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let node = Node::new(canonical).await;
        let mut verdicts = node.link.subscribe();
        let Node { shared, pipeline, link, .. } = node;
        let mut backfill = EtcBackfillSync::<MockNodeTypesWithDB> {
            shared: Arc::new(shared),
            state: State::Idle(Some(Box::new(pipeline))),
            pending: None,
            probe: BackfillProbe::default(),
        };
        let target = B256::repeat_byte(9);
        backfill.on_action(BackfillAction::Start(PipelineTarget::Sync(target)));
        let _ = poll_fn(|cx| backfill.poll(cx)).await;
        let finished = poll_fn(|cx| backfill.poll(cx)).await;
        assert_matches!(
            finished,
            BackfillEvent::Finished(Ok(ControlFlow::NoProgress { block_number: None }))
        );
        assert_eq!(
            verdicts.try_recv().unwrap(),
            Verdict { target, kind: VerdictKind::NoChunk },
            "the verdict was not published before the run ended"
        );
        assert!(!link.is_active());
    }

    #[tokio::test]
    async fn a_zero_hash_start_leaves_the_link_idle() {
        use futures::future::poll_fn;
        let node = Node::new(valid_chain(None, 3, STEADY_BLOCK_TIME, 0)).await;
        let Node { shared, pipeline, link, .. } = node;
        let mut backfill = EtcBackfillSync::<MockNodeTypesWithDB> {
            shared: Arc::new(shared),
            state: State::Idle(Some(Box::new(pipeline))),
            pending: None,
            probe: BackfillProbe::default(),
        };
        // The zero hash is never a target: no run begins, and nothing is started.
        backfill.on_action(BackfillAction::Start(PipelineTarget::Sync(B256::ZERO)));
        assert!(!link.is_active());
        assert!(poll_fn(|cx| std::task::Poll::Ready(backfill.poll(cx))).await.is_pending());
    }

    // ---- the index of total difficulties and the checks before the unwind ----------------------

    /// Runs the indexer to the head, as it does in the background, and checks that no canonical
    /// block, from the genesis block up, lacks a total difficulty afterwards.
    fn assert_every_canonical_block_has_a_td(node: &Node) {
        let store = TdStore::new(node.factory.clone());
        let mut runs = 0;
        while store.index_canonical(10_000).unwrap().is_some() {
            runs += 1;
            assert!(runs < 100);
        }
        let missing: Vec<u64> = (0..=node.factory.best_block_number().unwrap())
            .filter(|number| store.header_td(node.hash_at(*number).unwrap()).unwrap().is_none())
            .collect();
        assert!(missing.is_empty(), "canonical blocks without a total difficulty: {missing:?}");
    }

    #[tokio::test]
    async fn the_td_index_has_no_gap_after_a_backfill_in_several_sub_chunks() {
        // Sub-chunks of five from block 1: tips at 5, 10, 15 and 20. Storing only the tips left
        // the blocks below the middle ones for good: the indexer's binary search for its frontier
        // assumes the stored blocks are a prefix, and resumed above a stored tip.
        let canonical = valid_chain(None, 1, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 20, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();
        let mut node = Node::new(canonical).await;
        node.hand_over(0, &far);
        node.shared.chunk = 5;
        node.sync(head).await.unwrap();

        // The backfill itself left the blocks it wrote a prefix...
        let stored: Vec<bool> =
            (0..=20).map(|number| node.td_of(node.hash_at(number).unwrap()).is_some()).collect();
        assert!(stored.iter().all(|stored| *stored), "{stored:?}");
        // ...and the indexer finds nothing to do, nothing below a stored block is skipped.
        assert_every_canonical_block_has_a_td(&node);
        let store = TdStore::new(node.factory.clone());
        assert_eq!(store.index_canonical(10_000).unwrap(), None);
    }

    #[tokio::test]
    async fn the_td_index_has_no_gap_after_a_fork_that_unwound_part_of_the_chain() {
        let canonical = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(canonical.get(5), 12, FAST_BLOCK_TIME, 1);
        let head = fork.last().unwrap().hash();
        let mut node = Node::new(canonical).await;
        node.shared.chunk = 3;
        node.hand_over(5, &fork);

        node.sync(head).await.unwrap();

        assert_synced(&node, &fork);
        assert_every_canonical_block_has_a_td(&node);
        // The fork's total difficulty is the common prefix's plus its own, block by block.
        for (index, row) in fork.iter().enumerate() {
            let expected =
                total_difficulty(&node.canonical[..=5]) + total_difficulty(&fork[..=index]);
            assert_eq!(node.td_of(row.hash()), Some(expected), "block {}", row.number);
        }
    }

    #[tokio::test]
    async fn an_interrupted_chunk_and_the_chunks_after_it_leave_the_td_index_whole() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 18, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();
        let mut node = Node::new(canonical).await;
        node.hand_over(2, &far);
        write_headers(&node.factory, &far[..5], &etl()).unwrap();

        node.sync(head).await.unwrap();

        assert_synced(&node, &far);
        assert_every_canonical_block_has_a_td(&node);
    }

    #[tokio::test]
    async fn rows_that_do_not_link_are_refused_before_the_unwind() {
        // A fork below the database's tip: the unwind is what the checks must come before. A
        // chunk the driver built cannot be like this (`Chunk::new` refuses it); this is the
        // backfill's own defence.
        for damage in ["a row in the middle", "a missing row"] {
            let canonical = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
            let fork = valid_chain(canonical.get(5), 12, FAST_BLOCK_TIME, 1);
            let head = fork.last().unwrap().hash();
            let mut node = Node::new(canonical).await;
            let mut rows = fork.clone();
            match damage {
                "a row in the middle" => {
                    let other = valid_chain(fork.get(1), 12, FAST_BLOCK_TIME, 9);
                    rows[4] = other[2].clone();
                }
                _ => {
                    rows.remove(4);
                }
            }
            let base = base_of(&node.canonical[5], total_difficulty(&node.canonical[..=5]));
            // A hash that is not the head's would not be taken: key the chunk by its own tip.
            let tip = rows.last().unwrap().hash();
            node.link.offer_chunk(Chunk::unchecked(base, rows)).expect("the slot is empty");
            assert_eq!(tip, head, "the damaged chunk is for the same head");
            let old_head = node.hash_at(9);

            assert_declined(&mut node, head, VerdictKind::Inconsistent).await;

            assert_eq!(node.hash_at(9), old_head, "{damage}: the chain was unwound");
            assert_eq!(checkpoints(&node.factory).unwrap(), (9, 9), "{damage}");
            let recorded = node.factory.provider().unwrap().pipeline_unwind().unwrap();
            assert_eq!(recorded, None, "{damage}: an unwind was recorded");
            assert_eq!(
                ForkMarkStore::get(&node.factory).unwrap(),
                None,
                "{damage}: a mark was set"
            );
        }
    }

    // ---- a fork that fails a block before it beats the head it replaced ----------------------

    /// A node on ten blocks of rising difficulty, with a fork of twelve that leaves after block
    /// 5 and outgrows them handed over (sub-chunks of two). Returns the node, the fork and the
    /// first fork block that beats the old head.
    async fn a_node_with_a_heavier_fork() -> (Node, Vec<SealedHeader>, u64) {
        let canonical = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(canonical.get(5), 12, FAST_BLOCK_TIME, 1);
        let mut node = Node::new(canonical).await;
        node.shared.chunk = 2;
        node.hand_over(5, &fork);
        let old_td = total_difficulty(&node.canonical);
        let base = total_difficulty(&node.canonical[..=5]);
        let beating = fork
            .iter()
            .scan(base, |td, row| {
                *td += row.difficulty;
                Some((row.number, *td))
            })
            .find(|(number, td)| is_better_head((*td, *number), (old_td, 9)))
            .unwrap()
            .0;
        assert!(beating > 8, "the first sub-chunk has to be longer than a stage batch");
        (node, fork, beating)
    }

    /// The honest chain: the old chain's blocks above the fork point and more.
    fn honest_extension(node: &Node) -> Vec<SealedHeader> {
        let mut honest = node.canonical[6..].to_vec();
        honest.extend(valid_chain(node.canonical.last(), 6, FAST_BLOCK_TIME, 0));
        honest
    }

    #[tokio::test]
    async fn a_held_fork_run_writes_nothing_until_released() {
        let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
        let head = fork.last().unwrap().hash();
        let (hold, factory, link) =
            (node.shared.fork_hold.clone(), node.factory.clone(), node.link.clone());
        hold.arm();
        let probe = async {
            while !hold.is_held() {
                tokio::task::yield_now().await;
            }
            // The chunk is the run's, and nothing is written yet: no mark, no unwind.
            assert_eq!(ForkMarkStore::get(&factory).unwrap(), None);
            assert_eq!(checkpoints(&factory).unwrap(), (9, 9));
            assert_eq!(link.chunk_tip(), None);
            assert!(link.is_active());
            hold.release();
        };

        let (result, ()) = tokio::join!(node.sync(head), probe);

        let result = result.unwrap();
        assert_matches!(result, ControlFlow::Continue { .. });
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        assert_eq!(node.factory.best_block_number().unwrap(), fork.last().unwrap().number);
        assert!(beating <= fork.last().unwrap().number);
    }

    #[tokio::test]
    async fn a_fork_that_fails_a_block_in_its_first_chunk_leaves_the_node_on_its_base() {
        let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
        let head = fork.last().unwrap().hash();
        // A block inside the first sub-chunk, which the failing stage meets in its second batch:
        // the pipeline unwinds to that stage's checkpoint, block 7, above the base and below the
        // block that beats the old head.
        let bad = fork.iter().find(|row| row.number == beating - 1).unwrap().clone();
        *node.fail.lock().unwrap() = Some(bad.hash());
        let mut verdicts = node.link.subscribe();

        let result = node.sync(head).await;

        // Not an error (it would end the node): an unwind to the base, naming the bad block.
        let ControlFlow::Unwind { target, bad_block } = result.expect("the node ended") else {
            panic!("not an unwind");
        };
        assert_eq!((target, bad_block.block.hash), (5, bad.hash()));
        // The canonical head is the base, an ancestor of the old chain, and nothing of the fork
        // is left in the database.
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
        assert_eq!(node.factory.best_block_number().unwrap(), 5);
        assert_eq!(node.hash_at(5), Some(node.canonical[5].hash()));
        assert_eq!(node.hash_at(6), None);
        // The chunk and the fork mark are gone, the driver is told, the run is over.
        assert_eq!(node.link.chunk_tip(), None);
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Unwound { bad_block: bad.hash() } }
        );
        assert!(!node.link.is_active());
        assert_eq!(node.downloader.gaps.load(Ordering::SeqCst), 0);

        // The honest chain, which forks from the base's chain nowhere (it extends it), is
        // synced as a plain extension, and nothing the node learnt from the fork is in its way.
        *node.fail.lock().unwrap() = None;
        let honest = honest_extension(&node);
        node.hand_over(5, &honest);
        let result = node.sync(honest.last().unwrap().hash()).await.unwrap();
        assert_matches!(
            result,
            ControlFlow::Continue { block_number } if block_number == honest.last().unwrap().number
        );
        assert_synced(&node, &honest);
        assert_every_canonical_block_has_a_td(&node);
    }

    #[tokio::test]
    async fn a_fork_that_fails_after_it_beat_the_old_head_is_reported_as_the_pipeline_made_it() {
        // The bad block is above the one that beats the old head: whatever the pipeline unwinds
        // to is on a chain that already outweighs the one the node had, and stays.
        let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
        let head = fork.last().unwrap().hash();
        // The first sub-chunk ends at `beating`; the failure is in the sub-chunk after it.
        let bad = fork.iter().find(|row| row.number == beating + 1).unwrap().clone();
        *node.fail.lock().unwrap() = Some(bad.hash());

        let result = node.sync(head).await.expect("the node ended");

        let ControlFlow::Unwind { target, bad_block } = result else { panic!("not an unwind") };
        assert_eq!(bad_block.block.hash, bad.hash());
        assert!(target >= beating, "the node went back below the block that beats the old head");
        assert_eq!(node.factory.best_block_number().unwrap(), target);
        assert_eq!(node.link.chunk_tip(), None);
    }

    // ---- a run that cannot pass a block ends its chunk below it --------------------------------

    /// A node on blocks 0 to 2 with 18 more handed over (sub-chunks of five: 3 to 7, 8 to 12, ...),
    /// whose block `bad` the failing stage reports.
    async fn a_node_with_a_bad_block(bad: u64) -> (Node, Vec<SealedHeader>, SealedHeader) {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 18, STEADY_BLOCK_TIME, 0);
        let node = Node::new(canonical).await;
        node.hand_over(2, &far);
        let bad = far[(bad - 3) as usize].clone();
        *node.fail.lock().unwrap() = Some(bad.hash());
        (node, far, bad)
    }

    #[tokio::test]
    async fn a_bad_block_in_the_middle_of_a_sub_chunk_ends_the_chunk_at_its_parent() {
        // In the second sub-chunk the failing stage commits 8 and 9 and fails 11: the pipeline
        // unwinds to 9, and the run writes 10 again and runs every stage to it.
        let (mut node, far, bad) = a_node_with_a_bad_block(11).await;
        let head = far.last().unwrap().hash();
        let mut verdicts = node.link.subscribe();

        let result = node.sync(head).await.unwrap();

        let ControlFlow::Unwind { target, bad_block } = result else { panic!("not an unwind") };
        assert_eq!((target, bad_block.block.hash), (10, bad.hash()));
        assert_eq!(checkpoints(&node.factory).unwrap(), (10, 10));
        assert_eq!(highest_static_header(&node.factory), Some(10));
        assert_eq!(node.hash_at(10), Some(far[7].hash()));
        assert_eq!(node.hash_at(11), None);
        assert_eq!(node.factory.provider().unwrap().block_number(bad.hash()).unwrap(), None);
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Unwound { bad_block: bad.hash() } }
        );
        assert_eq!(node.link.chunk_tip(), None);
        assert_eq!(node.downloader.gaps.load(Ordering::SeqCst), 0);
        assert_every_canonical_block_has_a_td(&node);
    }

    #[tokio::test]
    async fn a_cut_whose_parent_the_pipeline_kept_writes_nothing_and_keeps_its_verdict() {
        // The stage commits 3 and 4 and fails 5: the headers up to 4 are still there, so the pass
        // only runs the stages after it. A stop asked for meanwhile does not hide the verdict.
        let (mut node, far, bad) = a_node_with_a_bad_block(5).await;
        let head = far.last().unwrap().hash();
        node.shared.stop.store(true, Ordering::SeqCst);
        node.shared.stop_after_chunks.store(1, Ordering::SeqCst);
        let mut verdicts = node.link.subscribe();
        let progress = node.link.progress();

        let result = node.sync(head).await.unwrap();

        let ControlFlow::Unwind { target, bad_block } = result else { panic!("not an unwind") };
        assert_eq!((target, bad_block.block.hash), (4, bad.hash()));
        assert_eq!(checkpoints(&node.factory).unwrap(), (4, 4));
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Unwound { bad_block: bad.hash() } }
        );
        // One write, then the cut pass's two indexing steps.
        assert_eq!(node.link.progress() - progress, 3);
    }

    #[tokio::test]
    async fn a_stage_that_names_the_end_of_its_range_is_cut_below_it_and_the_pass_verifies_it() {
        // As the Merkle stage, which checks the state root of the end of its range: the bad block
        // is the chunk's tip, named as the end of the last sub-chunk (18 to 20).
        let (mut node, far, bad) = a_node_with_a_bad_block(20).await;
        node.at_end.store(true, Ordering::SeqCst);
        node.batch.store(u64::MAX, Ordering::SeqCst);
        let result = node.sync(bad.hash()).await.unwrap();
        let ControlFlow::Unwind { target, bad_block } = result else { panic!("not an unwind") };
        assert_eq!((target, bad_block.block.hash), (19, bad.hash()));
        assert_eq!(checkpoints(&node.factory).unwrap(), (19, 19));
        assert_eq!(node.hash_at(19), Some(far[16].hash()));
    }

    #[tokio::test]
    async fn a_second_bad_block_ends_the_run_on_finish_and_is_the_one_reported() {
        // The stage commits 8 and 9, then names 11, the end of the batch that holds the bad block
        // 10. The chunk is cut to 10, and the pass names 10 too: one cut a run, so the node rests
        // on Finish (7), below the checkpoint the stage had committed.
        let (mut node, far, bad) = a_node_with_a_bad_block(10).await;
        let head = far.last().unwrap().hash();
        node.at_end.store(true, Ordering::SeqCst);
        let mut verdicts = node.link.subscribe();

        let result = node.sync(head).await.unwrap();

        let ControlFlow::Unwind { target, bad_block } = result else { panic!("not an unwind") };
        assert_eq!((target, bad_block.block.hash), (7, bad.hash()));
        assert_eq!(checkpoints(&node.factory).unwrap(), (7, 7));
        assert_eq!(node.hash_at(8), None);
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Unwound { bad_block: bad.hash() } }
        );
        assert_every_canonical_block_has_a_td(&node);
    }

    #[tokio::test]
    async fn a_fork_cut_at_or_past_the_block_that_beats_the_old_head_rests_there() {
        // The whole fork in one sub-chunk (6 to 17), so that the bad block can be above the block
        // that beats the old head.
        for (offset, beats) in [(1, true), (0, false)] {
            let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
            node.shared.chunk = 12;
            let head = fork.last().unwrap().hash();
            let bad = fork.iter().find(|row| row.number == beating + offset).unwrap().clone();
            *node.fail.lock().unwrap() = Some(bad.hash());
            let mut verdicts = node.link.subscribe();

            let result = node.sync(head).await.unwrap();

            let ControlFlow::Unwind { target, bad_block } = result else { panic!("not an unwind") };
            let rest = if beats { beating } else { 5 };
            assert_eq!((target, bad_block.block.hash), (rest, bad.hash()), "offset {offset}");
            assert_eq!(checkpoints(&node.factory).unwrap(), (rest, rest));
            let at_rest =
                if beats { fork[(rest - 6) as usize].hash() } else { node.canonical[5].hash() };
            assert_eq!(node.hash_at(rest), Some(at_rest));
            assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
            assert_eq!(
                verdicts.recv().await.unwrap(),
                Verdict { target: head, kind: VerdictKind::Unwound { bad_block: bad.hash() } }
            );
            assert_every_canonical_block_has_a_td(&node);
        }
    }

    #[test]
    fn a_chunk_may_end_above_finish_and_a_first_sub_chunk_only_past_the_block_that_beats() {
        let plan = |reaches| Plan {
            attachment: 5,
            first_index: 0,
            fork: true,
            first_chunk_reaches: reaches,
            alone_to: 0,
            tail_from: BlockNumber::MAX,
        };
        let cases = [
            // (first_chunk_reaches, finish, keep, may)
            (None, 5, 6, true),
            (None, 5, 5, false),
            (None, 9, 9, false),
            (None, 9, 10, true),
            (Some(12), 5, 11, false),
            (Some(12), 5, 12, true),
            (Some(12), 5, 13, true),
            (Some(12), 12, 11, false),
            (Some(12), 12, 13, true),
            (Some(12), 8, 11, false),
        ];
        for (reaches, finish, keep, may) in cases {
            let got = may_end_at(&plan(reaches), finish, keep);
            assert_eq!(got, may, "{reaches:?} {finish} {keep}");
        }
    }

    // ---- the state roots checked one block at a time -----------------------------------------

    /// Makes [`FailingStage`] check its whole range at once and only the end of it, as the
    /// Merkle stage checks a state root.
    fn as_merkle(node: &Node) {
        node.only_end.store(true, Ordering::SeqCst);
        node.batch.store(u64::MAX, Ordering::SeqCst);
        node.bodies.ranges.lock().unwrap().clear();
    }

    /// One range of the Bodies stage for each of `numbers`.
    fn one_by_one(numbers: RangeInclusive<u64>) -> Vec<RangeInclusive<u64>> {
        numbers.map(|number| number..=number).collect()
    }

    #[tokio::test]
    async fn a_wrong_state_root_in_a_chunks_tail_rests_the_node_on_its_parent() {
        // Sub-chunks of five and a tail of four: 3 to 7, 8 to 12 and 13 to 16, then one by one.
        // Without a tail, the end of the last sub-chunk (18 to 20) is the only root checked.
        for tail in [None, Some(4)] {
            let (mut node, far, bad) = a_node_with_a_bad_block(18).await;
            node.shared.tail = tail;
            as_merkle(&node);
            let head = far.last().unwrap().hash();
            let mut verdicts = node.link.subscribe();

            let result = node.sync(head).await.unwrap();

            if tail.is_none() {
                assert_matches!(result, ControlFlow::Continue { block_number: 20 });
                assert_synced(&node, &far);
                continue;
            }
            let ControlFlow::Unwind { target, bad_block } = result else { panic!("not an unwind") };
            assert_eq!((target, bad_block.block.hash), (17, bad.hash()));
            assert_eq!(checkpoints(&node.factory).unwrap(), (17, 17));
            assert_eq!(highest_static_header(&node.factory), Some(17));
            assert_eq!(node.hash_at(18), None);
            let mut expected = vec![3..=7, 8..=12, 13..=16];
            expected.extend(one_by_one(17..=18));
            assert_eq!(node.bodies.ranges(), expected);
            assert_eq!(
                verdicts.recv().await.unwrap(),
                Verdict { target: head, kind: VerdictKind::Unwound { bad_block: bad.hash() } }
            );
            assert_eq!(node.link.chunk_tip(), None);
            assert_every_canonical_block_has_a_td(&node);
        }
    }

    #[tokio::test]
    async fn a_chunk_below_the_last_required_block_has_no_tail() {
        // A required block above the tip pins the chunk: its tail goes in bulk. One below it
        // does not.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 18, STEADY_BLOCK_TIME, 0);
        let at_19 = alloy_eips::BlockNumHash::new(19, far[16].hash());
        let above = alloy_eips::BlockNumHash::new(40, B256::repeat_byte(0xaa));
        for (required, pinned) in [(above, true), (at_19, false)] {
            let mut node = Node::new(canonical.clone()).await;
            node.shared.tail = Some(4);
            node.link.replace_required(etc_consensus::RequiredBlocks::new([required]).unwrap());
            node.hand_over(2, &far);
            as_merkle(&node);

            let result = node.sync(far.last().unwrap().hash()).await.unwrap();

            assert_matches!(result, ControlFlow::Continue { block_number: 20 });
            assert_synced(&node, &far);
            let expected = if pinned {
                vec![3..=7, 8..=12, 13..=17, 18..=20]
            } else {
                [vec![3..=7, 8..=12, 13..=16], one_by_one(17..=20)].concat()
            };
            assert_eq!(node.bodies.ranges(), expected, "{required:?}");
        }
    }

    #[tokio::test]
    async fn a_fork_runs_each_block_up_to_the_one_that_beats_the_old_head_and_its_tail() {
        let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
        assert!(beating < 14, "a bulk sub-chunk between the window and the tail");
        (node.shared.chunk, node.shared.tail) = (12, Some(3));
        as_merkle(&node);

        let result = node.sync(fork.last().unwrap().hash()).await.unwrap();

        assert_matches!(result, ControlFlow::Continue { block_number: 17 });
        assert_synced(&node, &fork);
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        let mut expected = one_by_one(6..=beating);
        expected.push(beating + 1..=14);
        expected.extend(one_by_one(15..=17));
        assert_eq!(node.bodies.ranges(), expected);
    }

    #[tokio::test]
    async fn a_wrong_state_root_in_a_fork_rests_on_its_parent_only_past_the_block_that_beats() {
        // In the window the node goes back to the base (I1); in the tail it rests on the parent.
        let (_, _, beating) = a_node_with_a_heavier_fork().await;
        for (bad, rest) in [(beating - 1, 5), (16, 15)] {
            let (mut node, fork, _) = a_node_with_a_heavier_fork().await;
            (node.shared.chunk, node.shared.tail) = (12, Some(3));
            as_merkle(&node);
            let head = fork.last().unwrap().hash();
            let bad = fork[(bad - 6) as usize].clone();
            *node.fail.lock().unwrap() = Some(bad.hash());
            let mut verdicts = node.link.subscribe();

            let result = node.sync(head).await.unwrap();

            let ControlFlow::Unwind { target, bad_block } = result else { panic!("not an unwind") };
            assert_eq!((target, bad_block.block.hash), (rest, bad.hash()));
            assert_eq!(checkpoints(&node.factory).unwrap(), (rest, rest));
            let at_rest =
                if rest == 5 { node.canonical[5].hash() } else { fork[(rest - 6) as usize].hash() };
            assert_eq!(node.hash_at(rest), Some(at_rest));
            assert_eq!(node.hash_at(rest + 1), None);
            assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
            assert_eq!(
                verdicts.recv().await.unwrap(),
                Verdict { target: head, kind: VerdictKind::Unwound { bad_block: bad.hash() } }
            );
            assert_every_canonical_block_has_a_td(&node);
        }
    }

    #[tokio::test]
    async fn a_stall_in_a_forks_window_rests_on_its_base() {
        let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
        (node.shared.chunk, node.shared.tail, node.shared.stall) = (12, Some(3), TEST_STALL);
        let head = fork.last().unwrap().hash();
        node.bodies.withhold_from(beating - 1);
        let mut verdicts = node.link.subscribe();

        let result = node.sync(head).await.unwrap();

        assert_matches!(result, ControlFlow::Continue { block_number: 5 });
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
        assert_eq!(node.hash_at(5), Some(node.canonical[5].hash()));
        assert_eq!(node.hash_at(6), None);
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Stalled { block: beating - 1 } }
        );
    }

    #[tokio::test]
    async fn a_crash_in_a_forks_window_is_rolled_back_and_the_resumed_fork_has_the_same_window() {
        let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
        (node.shared.chunk, node.shared.tail) = (12, Some(3));
        node.shared.stop_after_chunks.store(2, Ordering::SeqCst);
        as_merkle(&node);
        let head = fork.last().unwrap().hash();

        // Two blocks of the window, then the crash: the mark protects the lighter prefix.
        let result = node.sync(head).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { block_number: 7 });
        let mark = ForkMark { base: 5, first: fork[0].hash(), beats_at: beating };
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), Some(mark));
        let settled =
            settle_fork_mark(&node.factory, |base| Ok(node.pipeline.unwind(base, None)?)).unwrap();
        assert!(settled);
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), Some(mark));

        // The resumed fork, a plain extension of the base now, is run as the first run was.
        node.hand_over(5, &fork);
        node.bodies.ranges.lock().unwrap().clear();
        let result = node.sync(head).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { block_number: 17 });
        assert_synced(&node, &fork);
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        let mut expected = one_by_one(6..=beating);
        expected.push(beating + 1..=14);
        expected.extend(one_by_one(15..=17));
        assert_eq!(node.bodies.ranges(), expected);
    }

    #[test]
    fn a_sub_chunk_is_one_block_in_the_window_and_the_tail_and_ends_below_the_tail() {
        let rows = valid_chain(None, 21, STEADY_BLOCK_TIME, 0)[6..].to_vec();
        let plan = |reaches, alone_to, tail_from| Plan {
            attachment: 5,
            first_index: 0,
            fork: true,
            first_chunk_reaches: reaches,
            alone_to,
            tail_from,
        };
        let cases = [
            // (first_chunk_reaches, alone_to, tail_from, next block, end block)
            (Some(8), 8, 18, 6, 6),
            (Some(8), 8, 18, 8, 8),
            (Some(8), 8, 18, 9, 12),
            (Some(8), 8, 18, 13, 16),
            (Some(8), 8, 18, 15, 17),
            (Some(8), 8, 18, 18, 18),
            (Some(8), 8, 18, 20, 20),
            (Some(12), 0, BlockNumber::MAX, 6, 12),
            (None, 0, 25, 17, 20),
            (None, 0, 6, 6, 6),
        ];
        for (reaches, alone_to, tail_from, next, end) in cases {
            let got = chunk_end(&plan(reaches, alone_to, tail_from), &rows, next - 6, 4);
            assert_eq!(rows[got].number, end, "{reaches:?} {alone_to} {tail_from} {next}");
        }
    }

    #[tokio::test]
    async fn a_crash_inside_a_cut_fork_pass_is_settled_as_any_crash_in_the_window() {
        // The pipeline unwound itself to the stage's checkpoint, above the base, with Finish on the
        // base: the startup rolls the node back to the base and keeps the mark.
        let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
        let mark = ForkMark { base: 5, first: fork[0].hash(), beats_at: beating };
        ForkMarkStore::set(&node.factory, mark).unwrap();
        node.pipeline.unwind(5, None).unwrap();
        write_headers(&node.factory, &fork[..3], &etl()).unwrap();
        assert_eq!(checkpoints(&node.factory).unwrap(), (8, 5));
        let settled =
            settle_fork_mark(&node.factory, |base| Ok(node.pipeline.unwind(base, None)?)).unwrap();
        assert!(settled);
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), Some(mark));

        // The cut pass completed at the block that beats the old head, the mark not yet deleted:
        // it goes, and nothing is unwound.
        let rows = &fork[..(beating - 5) as usize];
        write_headers(&node.factory, rows, &etl()).unwrap();
        let tip = rows.last().unwrap().hash();
        node.pipeline.run_until(StageId::Finish, Some(PipelineTarget::Sync(tip))).await.unwrap();
        assert_eq!(checkpoints(&node.factory).unwrap(), (beating, beating));
        let no_unwind = |_| -> eyre::Result<()> { unreachable!("nothing to unwind") };
        assert!(settle_fork_mark(&node.factory, no_unwind).unwrap());
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        assert_eq!(checkpoints(&node.factory).unwrap(), (beating, beating));
    }

    #[tokio::test]
    async fn a_crash_on_a_fork_that_never_beat_the_old_head_is_rolled_back_by_the_next_run() {
        let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
        let head = fork.last().unwrap().hash();
        // What a run leaves when it dies after the unwind and part of the first sub-chunk: its
        // mark, and the node on the first two blocks of the fork, which weigh less than the chain
        // it replaced.
        let mark = ForkMark { base: 5, first: fork[0].hash(), beats_at: beating };
        ForkMarkStore::set(&node.factory, mark).unwrap();
        node.pipeline.unwind(5, None).unwrap();
        write_headers(&node.factory, &fork[..2], &etl()).unwrap();
        node.pipeline
            .run_until(StageId::Finish, Some(PipelineTarget::Sync(fork[1].hash())))
            .await
            .unwrap();
        assert_eq!(checkpoints(&node.factory).unwrap(), (7, 7));
        // The target of the run is another head altogether: nothing is handed over for it.
        let mut verdicts = node.link.subscribe();

        let result = node.sync(B256::repeat_byte(0x77)).await.unwrap();

        // The node is back on the base, and says so; the unrelated target is declined, not
        // blamed.
        assert_matches!(result, ControlFlow::Continue { block_number: 5 });
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
        assert_eq!(node.hash_at(5), Some(node.canonical[5].hash()));
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: B256::repeat_byte(0x77), kind: VerdictKind::NoChunk }
        );
        // The mark stays for the run whose chunk is the same fork; the chunk handed over for the
        // fork was not the run's to take and is still there.
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), Some(mark));
        assert_eq!(node.link.chunk_tip(), Some(head));

        // That run syncs the fork again under the same protection, from the base.
        let result = node.sync(head).await.unwrap();
        assert_matches!(
            result,
            ControlFlow::Continue { block_number } if block_number == head_number(&fork)
        );
        assert_synced(&node, &fork);
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
    }

    /// A node left by a crash inside the first sub-chunk of a fork: the mark written, the node on
    /// the first two blocks of the fork (below the block that beats the old head), and nothing
    /// handed over.
    async fn a_node_that_crashed_on_a_fork_prefix() -> (Node, Vec<SealedHeader>, ForkMark) {
        let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
        node.link.drop_chunk();
        let mark = ForkMark { base: 5, first: fork[0].hash(), beats_at: beating };
        ForkMarkStore::set(&node.factory, mark).unwrap();
        node.pipeline.unwind(5, None).unwrap();
        write_headers(&node.factory, &fork[..2], &etl()).unwrap();
        node.pipeline
            .run_until(StageId::Finish, Some(PipelineTarget::Sync(fork[1].hash())))
            .await
            .unwrap();
        assert_eq!(checkpoints(&node.factory).unwrap(), (7, 7));
        (node, fork, mark)
    }

    #[tokio::test]
    async fn a_run_whose_rollback_removed_the_chunks_base_says_so_and_the_next_resumes() {
        let (mut node, fork, mark) = a_node_that_crashed_on_a_fork_prefix().await;
        let head = fork.last().unwrap().hash();
        // The driver anchored its chunk on the node's head, the fork's second block, which the
        // run's own rollback then removes.
        let td = total_difficulty(&node.canonical[..=5]) + total_difficulty(&fork[..2]);
        node.hand_over_on(ChunkBase { number: 7, hash: fork[1].hash(), td }, &fork[2..]);
        let mut verdicts = node.link.subscribe();
        let progress = node.link.progress();

        let result = node.sync(head).await.unwrap();

        // The node is on the base, and the verdict says the chunk was not at fault.
        assert_matches!(result, ControlFlow::Continue { block_number: 5 });
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
        assert_eq!(node.hash_at(6), None);
        let rolled_back = Verdict { target: head, kind: VerdictKind::RolledBack };
        assert_eq!(verdicts.recv().await.unwrap(), rolled_back);
        assert_eq!(node.link.progress() - progress, 1);
        assert_eq!(node.link.chunk_tip(), None);
        assert!(!node.link.is_active());
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), Some(mark));

        // The driver resolves again and anchors on the base: that run resumes the fork, and it
        // does not roll anything back this time, so no second `RolledBack` follows.
        node.hand_over(5, &fork);
        let result = node.sync(head).await.unwrap();
        let top = head_number(&fork);
        assert_matches!(result, ControlFlow::Continue { block_number } if block_number == top);
        assert_synced(&node, &fork);
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        let reached = Verdict { target: head, kind: VerdictKind::Reached };
        assert_eq!(verdicts.recv().await.unwrap(), reached);
    }

    // The `recover` hook itself is exercised only by the e2e crash test.
    #[tokio::test]
    async fn the_startup_rolls_a_node_on_a_fork_prefix_back_to_its_base_and_keeps_the_mark() {
        let (mut node, fork, mark) = a_node_that_crashed_on_a_fork_prefix().await;
        let head = fork.last().unwrap().hash();
        let progress = node.link.progress();
        // The first sub-chunk is stretched to the block that beats the old head, the rest are two.
        let rest = fork.len() - (mark.beats_at as usize - 5);
        let sub_chunks = 1 + rest.div_ceil(2);

        let settled =
            settle_fork_mark(&node.factory, |base| Ok(node.pipeline.unwind(base, None)?)).unwrap();

        assert!(settled);
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
        assert_eq!(node.hash_at(6), None);
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), Some(mark));
        // The driver's first chunk is anchored on the base and resumes the fork under the mark.
        node.hand_over(5, &fork);
        let result = node.sync(head).await.unwrap();
        let top = head_number(&fork);
        assert_matches!(result, ControlFlow::Continue { block_number } if block_number == top);
        assert_synced(&node, &fork);
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        // No unwind step in the run: each sub-chunk counts three.
        assert_eq!(node.link.progress() - progress, 3 * sub_chunks as u64);
    }

    #[tokio::test]
    async fn the_startup_rollback_with_the_nodes_own_stages_unwinds_the_database() {
        let (node, fork, mark) = a_node_that_crashed_on_a_fork_prefix().await;
        assert_eq!(node.hash_at(6), Some(fork[0].hash()));
        // Engine persistence moves the Era checkpoint with the others, though no stage ran.
        let provider = node.factory.provider_rw().unwrap();
        provider.save_stage_checkpoint(StageId::Era, StageCheckpoint::new(7)).unwrap();
        provider.commit().unwrap();

        let settled = settle_fork_mark(&node.factory, |base| {
            Ok(unwind_pipeline(&node.factory)?.unwind(base, None)?)
        })
        .unwrap();

        // Era, Headers, Bodies and Finish unwound; the stages the test database never ran have no
        // checkpoint above the base and are skipped.
        assert!(settled);
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
        assert_eq!(node.hash_at(6), None);
        assert_eq!(node.hash_at(5), Some(node.canonical[5].hash()));
        let provider = node.factory.provider().unwrap();
        let bodies = provider.get_stage_checkpoint(StageId::Bodies).unwrap().unwrap();
        assert_eq!(bodies.block_number, 5);
        let era = provider.get_stage_checkpoint(StageId::Era).unwrap().unwrap();
        assert_eq!(era.block_number, 5);
        assert_eq!(provider.pipeline_unwind().unwrap(), None);
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), Some(mark));
    }

    #[tokio::test]
    async fn settling_the_fork_mark_at_startup_decides_who_recovers() {
        use crate::fork_mark::KEY;
        use reth_db_api::models::PipelineUnwind;
        use reth_provider::MetadataWriter;

        let no_unwind = |_| -> eyre::Result<()> { unreachable!("nothing to unwind") };

        // No mark, or one that protects nothing (the node is off the fork): settled, and the mark
        // is gone.
        let (node, _fork, mark) = a_node_that_crashed_on_a_fork_prefix().await;
        let idle = ForkMark { first: B256::repeat_byte(1), ..mark };
        ForkMarkStore::clear(&node.factory).unwrap();
        assert!(settle_fork_mark(&node.factory, no_unwind).unwrap());
        ForkMarkStore::set(&node.factory, idle).unwrap();
        assert!(settle_fork_mark(&node.factory, no_unwind).unwrap());
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        // One whose fork the node has already passed `beats_at` on.
        ForkMarkStore::set(&node.factory, ForkMark { beats_at: 7, ..mark }).unwrap();
        assert!(settle_fork_mark(&node.factory, no_unwind).unwrap());
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);

        // A pending unwind (Reth's launch resumes it): the mark is left for the backfill.
        ForkMarkStore::set(&node.factory, mark).unwrap();
        let provider = node.factory.provider_rw().unwrap();
        let pending =
            PipelineUnwind { target: 3, stages: vec!["Headers".to_string()], bad_block: None };
        provider.write_pipeline_unwind(Some(&pending)).unwrap();
        provider.commit().unwrap();
        assert!(!settle_fork_mark(&node.factory, no_unwind).unwrap());
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), Some(mark));
        let provider = node.factory.provider_rw().unwrap();
        provider.write_pipeline_unwind(None).unwrap();
        provider.commit().unwrap();

        // A partial-trie unwind of Reth's launch in progress: the same.
        let provider = node.factory.provider_rw().unwrap();
        provider.write_metadata(PARTIAL_TRIE_UNWIND_KEY, vec![1]).unwrap();
        provider.commit().unwrap();
        assert!(!settle_fork_mark(&node.factory, no_unwind).unwrap());
        let provider = node.factory.provider_rw().unwrap();
        provider.delete_metadata(PARTIAL_TRIE_UNWIND_KEY).unwrap();
        provider.commit().unwrap();

        // A closure that fails fails the startup, and the mark stays.
        let err = settle_fork_mark(&node.factory, |_| Err(eyre::eyre!("disk"))).unwrap_err();
        assert!(err.to_string().contains("disk"), "{err}");
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), Some(mark));
        assert_eq!(checkpoints(&node.factory).unwrap(), (7, 7));

        // A mark that cannot be read fails it too, and stays as it is.
        let provider = node.factory.provider_rw().unwrap();
        provider.write_metadata(KEY, vec![2; 49]).unwrap();
        provider.commit().unwrap();
        let err = settle_fork_mark(&node.factory, no_unwind).unwrap_err();
        assert!(err.to_string().contains(KEY), "{err}");
        assert_eq!(node.factory.get_metadata(KEY).unwrap(), Some(vec![2; 49]));
    }

    fn head_number(chain: &[SealedHeader]) -> u64 {
        chain.last().unwrap().number
    }

    #[tokio::test]
    async fn a_fork_resumed_after_a_crash_that_fails_again_ends_on_its_base_again() {
        let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
        let head = fork.last().unwrap().hash();
        let mark = ForkMark { base: 5, first: fork[0].hash(), beats_at: beating };
        ForkMarkStore::set(&node.factory, mark).unwrap();
        // The node was unwound to the base by the crashed run (all it got to do), and the block
        // that fails is in the first sub-chunk.
        node.pipeline.unwind(5, None).unwrap();
        let bad = fork.iter().find(|row| row.number == beating - 1).unwrap().clone();
        *node.fail.lock().unwrap() = Some(bad.hash());

        let result = node.sync(head).await.expect("the node ended");

        let ControlFlow::Unwind { target, .. } = result else { panic!("not an unwind") };
        assert_eq!(target, 5);
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
        assert_eq!(node.link.chunk_tip(), None);
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
    }

    #[tokio::test]
    async fn a_fork_mark_that_does_not_apply_any_more_is_deleted_and_nothing_is_unwound() {
        let canonical = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(canonical.get(5), 12, FAST_BLOCK_TIME, 1);
        let mut node = Node::new(canonical).await;
        node.hand_over(5, &fork);
        let before = checkpoints(&node.factory).unwrap();
        // The fork is not in the database: the unwind never started.
        let mark = ForkMark { base: 5, first: fork[0].hash(), beats_at: 12 };
        ForkMarkStore::set(&node.factory, mark).unwrap();
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), Some(mark));

        node.sync(B256::repeat_byte(1)).await.unwrap();

        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        assert_eq!(checkpoints(&node.factory).unwrap(), before);
        assert_eq!(node.hash_at(9), Some(node.canonical[9].hash()));
    }

    // ---- an interrupted chunk blames only the chain it belongs to ------------------------------

    /// A node with three canonical blocks, a chain `far` of eight handed over for its head, and
    /// the first five blocks of another chain written to the database but not run, as a
    /// sub-chunk of a run that crashed.
    async fn a_node_with_an_interrupted_chunk_of_another_chain(
    ) -> (Node, Vec<SealedHeader>, Vec<SealedHeader>) {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 8, STEADY_BLOCK_TIME, 0);
        let other = valid_chain(canonical.last(), 5, STEADY_BLOCK_TIME, 4);
        let node = Node::new(canonical).await;
        node.hand_over(2, &far);
        write_headers(&node.factory, &other, &etl()).unwrap();
        assert_eq!(checkpoints(&node.factory).unwrap(), (7, 2));
        // Its third block is bad.
        *node.fail.lock().unwrap() = Some(other[2].hash());
        (node, far, other)
    }

    #[tokio::test]
    async fn an_interrupted_chunk_with_a_bad_block_does_not_blame_an_unrelated_target() {
        let (mut node, far, other) = a_node_with_an_interrupted_chunk_of_another_chain().await;
        let head = far.last().unwrap().hash();
        let mut verdicts = node.link.subscribe();

        let result = node.sync(head).await.unwrap();

        // The node rests where the sub-chunk began; the engine remembers the bad block.
        let ControlFlow::Unwind { target, bad_block } = result else { panic!("not an unwind") };
        assert_eq!((target, bad_block.block.hash), (2, other[2].hash()));
        assert_eq!(checkpoints(&node.factory).unwrap(), (2, 2));
        // The target's chunk is untouched and nobody was told it was bad.
        assert_eq!(node.link.chunk_tip(), Some(head));
        assert!(verdicts.try_recv().is_err(), "a verdict was published");
        assert!(!node.link.is_active());

        // Its next run goes on from the chunk.
        *node.fail.lock().unwrap() = None;
        let result = node.sync(head).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { block_number: 10 });
        assert_synced(&node, &far);
    }

    #[tokio::test]
    async fn an_interrupted_chunk_of_the_targets_own_chain_with_a_bad_block_condemns_it() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 8, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();
        let mut node = Node::new(canonical).await;
        node.hand_over(2, &far);
        write_headers(&node.factory, &far[..5], &etl()).unwrap();
        *node.fail.lock().unwrap() = Some(far[2].hash());
        let mut verdicts = node.link.subscribe();

        let result = node.sync(head).await.unwrap();

        let ControlFlow::Unwind { target, .. } = result else { panic!("not an unwind") };
        assert_eq!(target, 2);
        assert_eq!(checkpoints(&node.factory).unwrap(), (2, 2));
        assert_eq!(node.link.chunk_tip(), None);
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Unwound { bad_block: far[2].hash() } }
        );
    }

    // ---- covered chunks, the fork mark at startup, required blocks in the chunk ----------------

    #[tokio::test]
    async fn a_covered_extension_whose_first_own_block_fails_rests_on_its_own_local_head() {
        // The database holds blocks 0..=5 and the engine holds 6..=9 of the same chain in memory.
        // The driver covers 6..=9 and adds an extension whose first own block (10) is bad: the
        // chunk extends the local head, so the node rests on the covered tip (9), not on the
        // database's tip (5), which would throw away four valid blocks the engine had executed.
        let old = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let ext = valid_chain(old.get(9), 6, FAST_BLOCK_TIME, 0);
        let mut rows: Vec<SealedHeader> = old[6..=9].to_vec();
        rows.extend(ext.iter().cloned());
        let head = rows.last().unwrap().clone();
        let old_td = total_difficulty(&old);
        let mut node = Node::new(old[..6].to_vec()).await;
        node.shared.chunk = 2;
        node.local_head(old[9].clone(), Some(old_td));
        node.hand_over(5, &rows);
        *node.fail.lock().unwrap() = Some(ext[0].hash());

        let result = node.sync(head.hash()).await.expect("the node ended");

        let ControlFlow::Unwind { target, bad_block } = result else {
            panic!("not an unwind: {result:?}")
        };
        assert_eq!(bad_block.block.hash, ext[0].hash());
        assert_eq!(target, 9, "the node rests below its own valid head");
        assert_eq!(checkpoints(&node.factory).unwrap().1, 9);
    }

    #[tokio::test]
    async fn a_covered_chunk_that_replaces_the_engines_blocks_still_rests_on_the_database_tip() {
        // The same shape, but the chunk's covered prefix is not the local chain's: it replaces
        // the blocks the engine holds (database 0..=5, the engine's 6..=9 are another chain). If
        // it fails before it beats that head, the node rests on the database's tip.
        let old = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(old.get(5), 8, FAST_BLOCK_TIME, 1);
        let head = fork.last().unwrap().clone();
        let old_td = total_difficulty(&old);
        let mut node = Node::new(old[..6].to_vec()).await;
        node.shared.chunk = 2;
        node.local_head(old[9].clone(), Some(old_td));
        node.hand_over(5, &fork);
        *node.fail.lock().unwrap() = Some(fork[1].hash());

        let result = node.sync(head.hash()).await.expect("the node ended");

        let ControlFlow::Unwind { target, .. } = result else {
            panic!("not an unwind: {result:?}")
        };
        assert_eq!(target, 5);
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
    }

    #[tokio::test]
    async fn a_mark_left_at_the_base_by_a_crash_is_dropped_at_startup_and_unwinds_nothing_later() {
        let old = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(old.get(5), 12, FAST_BLOCK_TIME, 1);
        let mut node = Node::new(old[..6].to_vec()).await;
        // A crash right after the unwind, before the first write: the node rests on the base and
        // the mark is kept.
        let mark = ForkMark { base: 5, first: fork[0].hash(), beats_at: 15 };
        ForkMarkStore::set(&node.factory, mark).unwrap();
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));

        // The node starts: the old head is gone with the process, so the mark protects nothing.
        drop_idle_mark(&node.factory).unwrap();
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);

        // The node then follows that fork by other means (a run made without a mark stands in for
        // the engine's live import), and a backfill for any target starts before the fork has
        // passed the block the mark named: it must not unwind the adopted chain.
        node.hand_over(5, &fork[..3]);
        node.sync(fork[2].hash()).await.unwrap();
        assert_eq!(checkpoints(&node.factory).unwrap(), (8, 8));
        node.sync(B256::repeat_byte(7)).await.unwrap();
        assert_eq!(checkpoints(&node.factory).unwrap(), (8, 8), "the adopted chain was unwound");
    }

    #[tokio::test]
    async fn a_mark_that_cannot_be_read_fails_the_startup_and_the_run_and_is_kept() {
        use crate::fork_mark::KEY;
        use reth_provider::{MetadataProvider, MetadataWriter};

        let old = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(old.get(5), 4, FAST_BLOCK_TIME, 1);
        let mut node = Node::new(old[..6].to_vec()).await;
        let provider = node.factory.provider_rw().unwrap();
        provider.write_metadata(KEY, vec![2; 49]).unwrap();
        provider.commit().unwrap();

        // The startup refuses to go on, and so does a run, for any target, before it touches the
        // chunk or the database.
        let err = drop_idle_mark(&node.factory).unwrap_err();
        assert!(err.to_string().contains(KEY), "{err}");
        node.hand_over(5, &fork);
        let err = node.sync(fork.last().unwrap().hash()).await.unwrap_err();
        assert!(err.to_string().contains(KEY), "{err}");
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
        assert_eq!(node.link.chunk_tip(), Some(fork.last().unwrap().hash()));

        // The record is as it was.
        assert_eq!(node.factory.get_metadata(KEY).unwrap(), Some(vec![2; 49]));
    }

    #[tokio::test]
    async fn the_startup_keeps_a_mark_whose_fork_the_node_rests_on_for_the_run_to_roll_back() {
        // A crash inside the first sub-chunk leaves the node on a prefix of the fork that weighs
        // less than the head it replaced: the mark is the next run's reason to roll it back, so
        // the startup does not touch it, and a mark that does not apply any more is dropped.
        let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
        let mark = ForkMark { base: 5, first: fork[0].hash(), beats_at: beating };
        ForkMarkStore::set(&node.factory, mark).unwrap();
        node.pipeline.unwind(5, None).unwrap();
        write_headers(&node.factory, &fork[..2], &etl()).unwrap();
        node.pipeline
            .run_until(StageId::Finish, Some(PipelineTarget::Sync(fork[1].hash())))
            .await
            .unwrap();
        assert_eq!(checkpoints(&node.factory).unwrap(), (7, 7));

        drop_idle_mark(&node.factory).unwrap();
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), Some(mark));
        let result = node.sync(B256::repeat_byte(0x77)).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { block_number: 5 });

        // Past the block that beats the old head, or off the fork: nothing to keep.
        ForkMarkStore::set(&node.factory, ForkMark { beats_at: 5, ..mark }).unwrap();
        drop_idle_mark(&node.factory).unwrap();
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
    }

    #[tokio::test]
    async fn a_fork_run_the_pipeline_refuses_to_unwind_writes_nothing_and_says_so() {
        // the unwind of a fork is refused (pruned history). The run ends before it wrote
        // anything: the verdict says the unwind was refused and the database is as it was.
        let canonical = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(canonical.get(5), 12, FAST_BLOCK_TIME, 1);
        let head = fork.last().unwrap().hash();
        let mut node = Node::new(canonical.clone()).await;
        node.refuse_unwind.store(true, Ordering::SeqCst);
        node.hand_over(5, &fork);
        let mut verdicts = node.link.subscribe();
        let before = node.snapshot();
        let result = node.sync(head).await.unwrap();

        assert_matches!(result, ControlFlow::NoProgress { block_number: None });
        let verdict = verdicts.recv().await.unwrap();
        assert_matches!(verdict.kind, VerdictKind::UnwindRefused(_), "{verdict:?}");
        let (headers, finish, statics, _) = node.snapshot();
        assert_eq!((headers, finish, statics), (before.0, before.1, before.2));

        // Control: once the unwind is accepted, the same run goes through.
        node.refuse_unwind.store(false, Ordering::SeqCst);
        node.hand_over(5, &fork);
        node.sync(head).await.unwrap();
        assert_synced(&node, &fork);
    }

    #[tokio::test]
    async fn a_chunk_that_forks_far_below_the_database_tip_is_attached_and_unwound_to() {
        // The backfill puts no depth bound of its own on a fork: how deep one may go is the
        // driver's decision (`MAX_FORK_DEPTH`). A fork off block 4 of a chain of 80 attaches
        // there, however far below the tip, and is written over the old chain.
        let canonical = valid_chain(None, 80, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(canonical.get(4), 100, FAST_BLOCK_TIME, 1);
        let mut node = Node::new(canonical.clone()).await;
        node.hand_over(4, &fork);

        node.sync(fork.last().unwrap().hash()).await.unwrap();

        assert_synced(&node, &fork);
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        assert_eq!(node.hash_at(4), Some(canonical[4].hash()));
        assert_eq!(node.hash_at(5), Some(fork[0].hash()));
    }

    #[tokio::test]
    async fn a_required_block_in_the_covered_prefix_is_the_local_chains_not_the_peers() {
        // the first headers of a chunk may be local blocks the engine held in memory (the
        // covered prefix). A wrong block there is the node's own chain: the verdict says so and
        // nobody is to blame. A wrong block in the peer's headers keeps the old verdict.
        let canonical = valid_chain(None, 6, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 12, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();
        let wrong = B256::repeat_byte(0xaa);
        let required = |number: u64| {
            etc_consensus::RequiredBlocks::new([alloy_eips::BlockNumHash::new(number, wrong)])
                .unwrap()
        };
        let offer = |node: &Node, covered: usize| {
            let base = base_of(&node.canonical[5], total_difficulty(&node.canonical));
            let chunk = Chunk::new(base, far.clone()).unwrap().with_covered(covered);
            node.link.offer_chunk(chunk).expect("the slot is empty");
        };

        // In the prefix (the first four headers are the local chain's): the local chain's.
        let mut node = Node::new(canonical.clone()).await;
        node.link.replace_required(required(far[1].number));
        offer(&node, 4);
        assert_declined(&mut node, head, VerdictKind::RequiredBlockLocal { number: far[1].number })
            .await;

        // Past it, in the peer's own headers: the peer's.
        let mut node = Node::new(canonical.clone()).await;
        node.link.replace_required(required(far[6].number));
        offer(&node, 4);
        assert_declined(&mut node, head, VerdictKind::RequiredBlock { number: far[6].number })
            .await;

        // Both: the peer's conflict decides, whatever the order of the numbers.
        let mut node = Node::new(canonical.clone()).await;
        node.link.replace_required(
            etc_consensus::RequiredBlocks::new([
                alloy_eips::BlockNumHash::new(far[1].number, wrong),
                alloy_eips::BlockNumHash::new(far[6].number, wrong),
            ])
            .unwrap(),
        );
        offer(&node, 4);
        assert_declined(&mut node, head, VerdictKind::RequiredBlock { number: far[6].number })
            .await;

        // Nothing covered (a chunk built without a prefix): the same number is the peer's.
        let mut node = Node::new(canonical.clone()).await;
        node.link.replace_required(required(far[1].number));
        offer(&node, 0);
        assert_declined(&mut node, head, VerdictKind::RequiredBlock { number: far[1].number })
            .await;

        // A block the database holds already is the local chain's, whoever sent the header: a
        // chunk that starts below the database's tip and repeats its blocks.
        let mut node = Node::new(canonical.clone()).await;
        node.link.replace_required(required(canonical[4].number));
        let repeated: Vec<SealedHeader> =
            canonical[3..].iter().chain(far.iter()).cloned().collect();
        node.hand_over(2, &repeated);
        assert_declined(
            &mut node,
            head,
            VerdictKind::RequiredBlockLocal { number: canonical[4].number },
        )
        .await;
    }

    #[tokio::test]
    async fn required_blocks_the_plan_looks_only_at_the_numbers_of_the_chunk() {
        // `plan`: the check compares the required numbers that fall inside the chunk's headers. A
        // wrong required block below the chunk or above its tip is not looked at: the run writes
        // the chunk. The check runs before the "already in the database" test, so a chunk the
        // database holds already, with a wrong required block in it, is the local chain's verdict.
        let canonical = valid_chain(None, 6, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 12, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();
        let wrong = B256::repeat_byte(0xaa);
        let required = |numbers: &[u64]| {
            etc_consensus::RequiredBlocks::new(
                numbers.iter().map(|&number| alloy_eips::BlockNumHash::new(number, wrong)),
            )
            .unwrap()
        };

        // Below the chunk (blocks 2 and 5 of the database) and above it: written all the same.
        let mut node = Node::new(canonical.clone()).await;
        node.link.replace_required(required(&[2, 5, 40]));
        node.hand_over(5, &far);
        let result = node.sync(head).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { .. });
        assert_synced(&node, &far);

        // The chunk's first header and its tip are the peer's.
        for number in [far[0].number, far.last().unwrap().number] {
            let mut node = Node::new(canonical.clone()).await;
            node.link.replace_required(required(&[number]));
            node.hand_over(5, &far);
            assert_declined(&mut node, head, VerdictKind::RequiredBlock { number }).await;
        }

        // The database holds the chunk already: the local chain's verdict, not `Reached`.
        let mut node = Node::new(canonical).await;
        node.hand_over(5, &far);
        let result = node.sync(head).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { .. });
        node.link.replace_required(required(&[far[3].number]));
        node.hand_over(5, &far);
        assert_declined(&mut node, head, VerdictKind::RequiredBlockLocal { number: far[3].number })
            .await;
    }

    #[tokio::test]
    async fn nothing_but_the_fork_mark_is_persistent() {
        // The whole of a far sync's own state on disk is the fork mark in Reth's Metadata table:
        // a chunk handed to the link and not yet taken leaves none of it behind.
        let canonical = valid_chain(None, 6, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 12, STEADY_BLOCK_TIME, 0);
        let node = Node::new(canonical).await;
        node.hand_over(5, &far);
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
        assert_eq!(highest_static_header(&node.factory), Some(5));
        // A restart: the link of a new boot has no chunk.
        assert_eq!(pair(RequiredBlocks::none()).0.chunk_tip(), None);
    }

    // ---- a body nobody serves: the watchdog of `run_watched`
    // -------------------------------------

    /// A stall time short enough for a test and far longer than a pass over a few empty blocks.
    const TEST_STALL: Duration = Duration::from_millis(300);

    #[tokio::test]
    async fn a_sub_chunk_whose_body_never_comes_is_given_up_and_its_headers_unwound() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 18, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();
        let mut node = Node::new(canonical).await;
        node.shared.stall = TEST_STALL;
        node.hand_over(2, &far);
        // The first sub-chunk (3 to 7) gets its bodies; nobody serves the body of block 9, in the
        // second (8 to 12).
        node.bodies.withhold_from(9);
        let mut verdicts = node.link.subscribe();

        let result = node.sync(head).await.unwrap();

        // The run ends instead of waiting for ever: the node rests at the end of the first
        // sub-chunk, and nothing of the second is left, not even in the hash index.
        assert_matches!(result, ControlFlow::Continue { block_number: 7 });
        assert_eq!(checkpoints(&node.factory).unwrap(), (7, 7));
        let bodies = node.factory.get_stage_checkpoint(StageId::Bodies).unwrap().unwrap();
        assert_eq!(bodies.block_number, 7);
        assert_eq!(highest_static_header(&node.factory), Some(7));
        assert_eq!(node.hash_at(8), None);
        assert_eq!(node.factory.provider().unwrap().block_number(far[5].hash()).unwrap(), None);
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Stalled { block: 8 } }
        );
        assert!(!node.link.is_active());
        assert_eq!(node.link.chunk_tip(), None);
        // The downloader was left on a range with no header, past the end of the old one (8 to
        // 12), so that it dropped what it had.
        assert_eq!(node.bodies.ranges().last(), Some(&(8..=13)));

        // A source that serves the bodies: the same chain, from where the node rests, is synced
        // by the same pipeline.
        node.bodies.withhold_from(u64::MAX);
        node.hand_over_above(7, &far[5..]);
        let result = node.sync(head).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { block_number: 20 });
        assert_synced(&node, &far);
        assert_every_canonical_block_has_a_td(&node);
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Reached }
        );
    }

    #[tokio::test]
    async fn bodies_the_downloader_sends_after_a_stalled_run_are_thrown_away() {
        // Reth's downloader runs on a task of its own: a withheld body that arrives after the run
        // was given up comes out of it with the bodies after it, for headers the unwind removed.
        // The reset takes them before any run can.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let withheld = valid_chain(canonical.last(), 18, STEADY_BLOCK_TIME, 0);
        let other = valid_chain(canonical.last(), 18, STEADY_BLOCK_TIME, 1);
        assert_ne!(withheld[0].hash(), other[0].hash());
        let mut node = Node::new(canonical).await;
        node.shared.stall = TEST_STALL;
        node.hand_over(2, &withheld);
        node.bodies.withhold_from(3);
        let (factory, bodies) = (node.factory.clone(), node.bodies.clone());
        let late: Vec<_> = withheld[..5].iter().cloned().map(BlockResponse::Empty).collect();
        let headers = || checkpoints(&factory).unwrap().0;
        let arrives = async {
            // The run wrote its headers and gave up, which unwound them: the late bodies come.
            while headers() <= 2 {
                tokio::task::yield_now().await;
            }
            while headers() > 2 {
                tokio::task::yield_now().await;
            }
            bodies.late.lock().unwrap().push(late);
        };

        let (result, ()) = tokio::join!(node.sync(withheld.last().unwrap().hash()), arrives);

        assert_matches!(result.unwrap(), ControlFlow::Continue { block_number: 2 });
        assert!(node.bodies.late.lock().unwrap().is_empty(), "the late bodies were not taken");
        assert_eq!(checkpoints(&node.factory).unwrap(), (2, 2));
        node.bodies.withhold_from(u64::MAX);
        node.hand_over(2, &other);
        let result = node.sync(other.last().unwrap().hash()).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { block_number: 20 });
        assert_synced(&node, &other);
        let provider = node.factory.provider().unwrap();
        for row in &other {
            let block = provider.block(row.number.into()).unwrap().expect("a block");
            assert_eq!(block.header, **row, "block {}", row.number);
        }
    }

    #[tokio::test]
    async fn a_fork_whose_first_sub_chunk_stalls_rests_on_its_base_without_a_mark() {
        let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
        node.shared.stall = TEST_STALL;
        let head = fork.last().unwrap().hash();
        // The first sub-chunk is stretched to the block that beats the old head, whose body
        // nobody serves.
        node.bodies.withhold_from(beating);
        let mut verdicts = node.link.subscribe();

        let result = node.sync(head).await.unwrap();

        // The node rests on the attachment, an ancestor of both chains (I1), with nothing of the
        // fork and no mark left; nothing is named invalid.
        assert_matches!(result, ControlFlow::Continue { block_number: 5 });
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
        assert_eq!(node.factory.best_block_number().unwrap(), 5);
        assert_eq!(node.hash_at(5), Some(node.canonical[5].hash()));
        assert_eq!(node.hash_at(6), None);
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Stalled { block: 6 } }
        );
        assert!(!node.link.is_active());

        // The honest chain extends the base and is synced as a plain extension.
        node.bodies.withhold_from(u64::MAX);
        let honest = honest_extension(&node);
        node.hand_over(5, &honest);
        let result = node.sync(honest.last().unwrap().hash()).await.unwrap();
        assert_matches!(
            result,
            ControlFlow::Continue { block_number } if block_number == honest.last().unwrap().number
        );
        assert_synced(&node, &honest);
        assert_every_canonical_block_has_a_td(&node);
    }

    #[tokio::test]
    async fn a_stalled_sub_chunk_ends_at_its_last_stored_body_without_asking_for_more() {
        // Bodies come two at a time and nobody serves 11's: the Bodies stage stored 8 and 9 of the
        // second sub-chunk (8 to 12) when the run stalls. A stop due after that sub-chunk does not
        // hide the verdict.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 18, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();
        let mut node = Node::new(canonical).await;
        node.shared.stall = TEST_STALL;
        node.shared.stop_after_chunks.store(2, Ordering::SeqCst);
        node.hand_over(2, &far);
        node.bodies.in_lots_of(2);
        node.bodies.withhold_from(11);
        let mut verdicts = node.link.subscribe();

        let result = node.sync(head).await.unwrap();

        assert_matches!(result, ControlFlow::Continue { block_number: 9 });
        assert_eq!(checkpoints(&node.factory).unwrap(), (9, 9));
        assert_eq!(highest_static_header(&node.factory), Some(9));
        assert_eq!(node.hash_at(10), None);
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Stalled { block: 10 } }
        );
        // The downloader was reset past the old range (10 to 12), and the pass to 9 asked for
        // nothing after that.
        assert_eq!(node.bodies.ranges().last(), Some(&(10..=13)));
        assert_every_canonical_block_has_a_td(&node);

        assert_eq!(node.shared.stop_after_chunks.load(Ordering::SeqCst), 1);
        node.shared.stop_after_chunks.store(0, Ordering::SeqCst);
        node.bodies.withhold_from(u64::MAX);
        node.hand_over_above(9, &far[7..]);
        let result = node.sync(head).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { block_number: 20 });
        assert_synced(&node, &far);
    }

    #[tokio::test]
    async fn a_stall_with_every_body_stored_gives_the_run_up() {
        // A stage after Bodies never gets ready: nothing is above the last stored body, so the run
        // goes back to Finish instead of running to the same tip again, and again.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 5, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();
        let mut node = Node::new(canonical).await;
        node.shared.stall = TEST_STALL;
        node.hand_over(2, &far);
        node.hang.store(true, Ordering::SeqCst);
        let mut verdicts = node.link.subscribe();

        let result = tokio::time::timeout(Duration::from_secs(30), node.sync(head))
            .await
            .expect("the run ends")
            .unwrap();

        assert_matches!(result, ControlFlow::Continue { block_number: 2 });
        assert_eq!(checkpoints(&node.factory).unwrap(), (2, 2));
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Stalled { block: 8 } }
        );
    }

    #[tokio::test]
    async fn a_stalled_fork_rests_on_its_last_stored_body_only_past_the_block_that_beats() {
        // One sub-chunk (6 to 17), bodies one at a time: the last stored body is the block that
        // beats the old head, or the one below it.
        for (withheld, beats) in [(1, true), (0, false)] {
            let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
            node.shared.chunk = 12;
            node.shared.stall = TEST_STALL;
            node.bodies.in_lots_of(1);
            node.bodies.withhold_from(beating + withheld);
            let head = fork.last().unwrap().hash();
            let mut verdicts = node.link.subscribe();

            let result = node.sync(head).await.unwrap();

            let rest = if beats { beating } else { 5 };
            assert_matches!(result, ControlFlow::Continue { block_number } if block_number == rest);
            assert_eq!(checkpoints(&node.factory).unwrap(), (rest, rest));
            assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
            let block = beating + withheld;
            assert_eq!(
                verdicts.recv().await.unwrap(),
                Verdict { target: head, kind: VerdictKind::Stalled { block } }
            );
        }
    }

    #[tokio::test]
    async fn a_bad_block_below_the_last_stored_body_cuts_the_chunk_below_it() {
        // The run stalls with 9 stored and ends the chunk there; the pass to 9 fails it: the chunk
        // ends at 8 and the verdict names 9.
        let (mut node, far, bad) = a_node_with_a_bad_block(9).await;
        node.shared.stall = TEST_STALL;
        node.bodies.in_lots_of(2);
        node.bodies.withhold_from(11);
        let head = far.last().unwrap().hash();
        let mut verdicts = node.link.subscribe();

        let result = node.sync(head).await.unwrap();

        let ControlFlow::Unwind { target, bad_block } = result else { panic!("not an unwind") };
        assert_eq!((target, bad_block.block.hash), (8, bad.hash()));
        assert_eq!(checkpoints(&node.factory).unwrap(), (8, 8));
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Unwound { bad_block: bad.hash() } }
        );
    }

    #[tokio::test]
    async fn a_cut_pass_whose_bodies_nobody_serves_again_rests_on_what_was_stored_or_on_finish() {
        // Each body is served once, so the pass after the cut stalls: an extension cut at 10 keeps
        // the 9 stored; a fork cut at the block that beats the old head stored nothing and goes
        // back to its base. Both name the bad block.
        let (mut node, far, bad) = a_node_with_a_bad_block(11).await;
        node.shared.stall = TEST_STALL;
        node.bodies.serve_once();
        let head = far.last().unwrap().hash();
        let mut verdicts = node.link.subscribe();
        let result = node.sync(head).await.unwrap();
        let ControlFlow::Unwind { target, bad_block } = result else { panic!("not an unwind") };
        assert_eq!((target, bad_block.block.hash), (9, bad.hash()));
        assert_eq!(checkpoints(&node.factory).unwrap(), (9, 9));
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Unwound { bad_block: bad.hash() } }
        );

        let (mut node, fork, beating) = a_node_with_a_heavier_fork().await;
        node.shared.chunk = 12;
        node.shared.stall = TEST_STALL;
        node.batch.store(u64::MAX, Ordering::SeqCst);
        node.bodies.serve_once();
        let bad = fork.iter().find(|row| row.number == beating + 1).unwrap().clone();
        *node.fail.lock().unwrap() = Some(bad.hash());
        let head = fork.last().unwrap().hash();
        let mut verdicts = node.link.subscribe();
        let result = node.sync(head).await.unwrap();
        let ControlFlow::Unwind { target, bad_block } = result else { panic!("not an unwind") };
        assert_eq!((target, bad_block.block.hash), (5, bad.hash()));
        assert_eq!(checkpoints(&node.factory).unwrap(), (5, 5));
        assert_eq!(node.hash_at(5), Some(node.canonical[5].hash()));
        assert_eq!(ForkMarkStore::get(&node.factory).unwrap(), None);
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Unwound { bad_block: bad.hash() } }
        );
    }

    #[tokio::test]
    async fn an_interrupted_sub_chunk_whose_body_never_comes_is_given_up_by_resume_first() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 8, STEADY_BLOCK_TIME, 0);
        let head = far.last().unwrap().hash();

        // After a restart: the headers of a sub-chunk (3 to 7) were written and nobody serves its
        // bodies; the slot is empty, so nobody is blamed and the target declines with `NoChunk`.
        let mut node = Node::new(canonical.clone()).await;
        node.shared.stall = TEST_STALL;
        write_headers(&node.factory, &far[..5], &etl()).unwrap();
        node.bodies.withhold_from(3);
        let mut verdicts = node.link.subscribe();
        let result = node.sync(B256::repeat_byte(7)).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { block_number: 2 });
        assert_eq!(checkpoints(&node.factory).unwrap(), (2, 2));
        assert_eq!(highest_static_header(&node.factory), Some(2));
        assert_eq!(verdicts.recv().await.unwrap().kind, VerdictKind::NoChunk);
        assert!(!node.link.is_active());

        // In the same process, the interrupted sub-chunk a part of the target's chunk: the chunk
        // is condemned with it.
        let mut node = Node::new(canonical).await;
        node.shared.stall = TEST_STALL;
        node.hand_over(2, &far);
        write_headers(&node.factory, &far[..5], &etl()).unwrap();
        node.bodies.withhold_from(3);
        let mut verdicts = node.link.subscribe();
        let result = node.sync(head).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { block_number: 2 });
        assert_eq!(checkpoints(&node.factory).unwrap(), (2, 2));
        assert_eq!(
            verdicts.recv().await.unwrap(),
            Verdict { target: head, kind: VerdictKind::Stalled { block: 3 } }
        );
        assert_eq!(node.link.chunk_tip(), None);

        // Bodies served again: the chunk, handed over anew, is synced.
        node.bodies.withhold_from(u64::MAX);
        node.hand_over(2, &far);
        let result = node.sync(head).await.unwrap();
        assert_matches!(result, ControlFlow::Continue { block_number: 10 });
        assert_synced(&node, &far);
    }
}

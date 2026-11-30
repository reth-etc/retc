//! Submission of solved work: `eth_submitWork` and the CPU miner both come in through
//! [`Submitter::submit`]. One task verifies in arrival order; with a dataset store a seal is
//! checked over the full dataset once it exists, and over the epoch cache meanwhile.

use crate::work::{is_stale, Template, WorkRegistry};
use alloy_consensus::Header;
use alloy_primitives::{B256, B64};
use etc_chainspec::EtcChainSpec;
use etc_consensus::{EtcConsensus, EtcConsensusError};
use etc_etchash::{
    check_seal, hashimoto_full, seal_hash, store::DatasetStore, CacheEpoch, DatasetLookup,
};
use etc_sync::{link::DriverEnd, local::LocalBlocks};
use reth_ethereum_primitives::Block;
use reth_primitives_traits::SealedBlock;
use std::{fmt, sync::Arc};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{debug, warn};

#[cfg(any(test, feature = "test-utils"))]
mod test_support;
#[cfg(any(test, feature = "test-utils"))]
pub use test_support::{QueuedSolution, QueuedSolutions};

/// Hands a sealed block to the driver's local queue; `false` when it is not taken.
type Sink = Box<dyn Fn(SealedBlock<Block>) -> bool + Send + 'static>;

/// How a submission ended, as the metric labels it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    UnknownWork,
    InvalidSeal,
    TooOld,
    Backfill,
    QueueFull,
    Queued,
    /// The verifier task is gone (shutdown) or its answer was lost.
    Stopped,
    /// The verification itself panicked or was cancelled; not the miner's fault.
    InternalError,
}

impl Outcome {
    const fn label(self) -> &'static str {
        match self {
            Self::UnknownWork => "unknown_work",
            Self::InvalidSeal => "invalid_seal",
            Self::TooOld => "too_old",
            Self::Backfill => "backfill",
            Self::QueueFull => "queue_full",
            Self::Queued => "queued",
            Self::Stopped => "stopped",
            Self::InternalError => "internal_error",
        }
    }

    fn record(self) -> bool {
        metrics::counter!("etc_mining_submissions_total", "outcome" => self.label()).increment(1);
        self == Self::Queued
    }
}

/// A full dataset as the verifier reads it.
type FullDataset = Arc<dyn DatasetLookup + Send + Sync>;

/// Where submissions find full datasets: the [`DatasetStore`], or a test double.
trait Datasets: fmt::Debug + Send + Sync {
    fn epoch(&self, block_number: u64) -> CacheEpoch;
    /// The epoch after `epoch`.
    fn next_epoch(&self, epoch: CacheEpoch) -> CacheEpoch;
    /// The dataset of `epoch` and its size in bytes, if it is ready.
    fn get(&self, epoch: CacheEpoch) -> Option<(usize, FullDataset)>;
    /// Starts generating `epoch` in the background.
    fn generate(&self, epoch: CacheEpoch);
}

impl Datasets for DatasetStore {
    fn epoch(&self, block_number: u64) -> CacheEpoch {
        self.cache_epoch(block_number)
    }

    fn next_epoch(&self, epoch: CacheEpoch) -> CacheEpoch {
        Self::next_epoch(self, epoch)
    }

    fn get(&self, epoch: CacheEpoch) -> Option<(usize, FullDataset)> {
        Self::get(self, epoch).map(|dataset| (dataset.full_size(), dataset as FullDataset))
    }

    fn generate(&self, epoch: CacheEpoch) {
        Self::generate(self, epoch);
    }
}

struct Request {
    template: Template,
    nonce: B64,
    mix_hash: B256,
    datasets: Option<Arc<dyn Datasets>>,
    reply: oneshot::Sender<bool>,
}

/// The way in for solved work. Cheap to clone; the verifier task ends when the last clone is
/// dropped.
#[derive(Debug, Clone)]
pub struct Submitter {
    registry: WorkRegistry,
    queue: mpsc::UnboundedSender<Request>,
    datasets: Option<Arc<dyn Datasets>>,
}

impl Submitter {
    /// Starts the verifier task (on the current Tokio runtime). A solution for the work in
    /// `registry` is checked with `consensus` unless `noverify`, refused when its number is `7`
    /// or more behind the block sealed on the head number `head` (`head + 1`) or while `link` has
    /// a backfill run, and otherwise queued on `local`.
    pub fn new(
        registry: WorkRegistry,
        consensus: Arc<EtcConsensus<EtcChainSpec>>,
        link: DriverEnd,
        local: LocalBlocks,
        head: watch::Receiver<u64>,
        noverify: bool,
    ) -> Self {
        Self::with_sink(
            registry,
            consensus,
            link,
            Box::new(move |block| local.submit(block)),
            head,
            noverify,
        )
    }

    fn with_sink(
        registry: WorkRegistry,
        consensus: Arc<EtcConsensus<EtcChainSpec>>,
        link: DriverEnd,
        sink: Sink,
        head: watch::Receiver<u64>,
        noverify: bool,
    ) -> Self {
        let (queue, requests) = mpsc::unbounded_channel();
        tokio::spawn(verify_loop(requests, consensus, link, sink, head, noverify));
        Self { registry, queue, datasets: None }
    }

    /// Verifies this handle's submissions and its clones' over the full dataset of `store` when
    /// it is ready, else with the epoch cache while the dataset generates in the background. A
    /// ready dataset also starts the next epoch's, so a node without a CPU miner stays ahead.
    pub fn with_dataset(self, store: DatasetStore) -> Self {
        self.with_datasets(Arc::new(store))
    }

    fn with_datasets(mut self, datasets: Arc<dyn Datasets>) -> Self {
        self.datasets = Some(datasets);
        self
    }

    /// Submits a solution for the work `pow_hash`. `true` when the sealed block was queued for the
    /// driver (the import runs after the answer); `false` for unknown or too old work, a failed
    /// seal, a backfill run or a full queue. Never an error.
    pub async fn submit(&self, pow_hash: B256, nonce: B64, mix_hash: B256) -> bool {
        let Some(template) = self.registry.get(&pow_hash) else {
            return Outcome::UnknownWork.record();
        };
        let (reply, answer) = oneshot::channel();
        let datasets = self.datasets.clone();
        if self.queue.send(Request { template, nonce, mix_hash, datasets, reply }).is_err() {
            return Outcome::Stopped.record();
        }
        match answer.await {
            Ok(accepted) => accepted,
            Err(_) => Outcome::Stopped.record(),
        }
    }
}

async fn verify_loop(
    mut requests: mpsc::UnboundedReceiver<Request>,
    consensus: Arc<EtcConsensus<EtcChainSpec>>,
    link: DriverEnd,
    sink: Sink,
    head: watch::Receiver<u64>,
    noverify: bool,
) {
    while let Some(Request { template, nonce, mix_hash, datasets, reply }) = requests.recv().await {
        let number = template.header().number;
        let verify = {
            let consensus = consensus.clone();
            tokio::task::spawn_blocking(move || {
                seal(&template, nonce, mix_hash, &consensus, datasets.as_deref(), noverify)
            })
        };
        let outcome = match verify.await {
            Ok(Ok(block)) => {
                if is_stale(number, *head.borrow()) {
                    Outcome::TooOld
                } else if link.is_active() {
                    warn!(target: "etc::mining", number, "solution lost to a backfill run");
                    Outcome::Backfill
                } else if sink(block) {
                    Outcome::Queued
                } else {
                    Outcome::QueueFull
                }
            }
            Ok(Err(err)) => {
                debug!(target: "etc::mining", number, %err, "submitted seal refused");
                Outcome::InvalidSeal
            }
            Err(err) => {
                warn!(target: "etc::mining", number, %err, "seal verification did not finish");
                Outcome::InternalError
            }
        };
        // The submitter may have given up waiting.
        let _ = reply.send(outcome.record());
    }
}

/// The template with the solution written into a copy of its header, verified unless `noverify`.
fn seal(
    template: &Template,
    nonce: B64,
    mix_hash: B256,
    consensus: &EtcConsensus<EtcChainSpec>,
    datasets: Option<&dyn Datasets>,
    noverify: bool,
) -> Result<SealedBlock<Block>, EtcConsensusError> {
    let mut header = template.header().clone();
    header.nonce = nonce;
    header.mix_hash = mix_hash;
    if !noverify {
        verify(&header, consensus, datasets)?;
    }
    let mut block = template.clone_sealed_block().into_block();
    block.header = header;
    Ok(SealedBlock::seal_slow(block))
}

/// Checks the seal over the full dataset when `datasets` has it ready (and starts the next
/// epoch's), else with the epoch cache, asking `datasets` to generate the missing one.
fn verify(
    header: &Header,
    consensus: &EtcConsensus<EtcChainSpec>,
    datasets: Option<&dyn Datasets>,
) -> Result<(), EtcConsensusError> {
    // A zero difficulty has no target; the cache path refuses it before hashing.
    let full = datasets.filter(|_| !header.difficulty.is_zero()).and_then(|datasets| {
        let epoch = datasets.epoch(header.number);
        let full = datasets.get(epoch);
        // The store ignores a generation that is mapped, loadable, running or backing off.
        datasets.generate(if full.is_some() { datasets.next_epoch(epoch) } else { epoch });
        full
    });
    let Some((full_size, dataset)) = full else {
        return consensus.verify_seal(header);
    };
    let nonce = u64::from_be_bytes(header.nonce.0);
    let (mix_hash, result) = hashimoto_full(seal_hash(header), nonce, full_size, &*dataset);
    Ok(check_seal(header, mix_hash, result)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::work::STALE_THRESHOLD;
    use alloy_consensus::{BlockHeader as _, Header};
    use alloy_primitives::U256;
    use etc_chainspec::{EtcHardforks, ETHASH_EPOCH_LENGTH, MORDOR};
    use etc_consensus::{test_utils::test_consensus, RequiredBlocks};
    use etc_etchash::{
        dataset::{file_name, MAGIC},
        dataset_size, hashimoto_light, make_cache, meets_target, seed_hash,
        test_utils::solve,
        CacheLookup, EpochSchedule,
    };
    use etc_sync::{link, local};
    use reth_primitives_traits::RecoveredBlock;
    use reth_stages_api::PipelineTarget;
    use std::{
        io::Write as _,
        sync::{
            atomic::{AtomicUsize, Ordering},
            LazyLock, Mutex,
        },
    };

    const DIFFICULTY: u64 = 16;

    struct Fixture {
        submitter: Submitter,
        registry: WorkRegistry,
        head: watch::Sender<u64>,
        queued: Arc<Mutex<Vec<SealedBlock<Block>>>>,
        backfill: link::BackfillEnd,
        schedule: EpochSchedule,
    }

    fn fixture(noverify: bool, capacity: usize) -> Fixture {
        let schedule = EpochSchedule::new(MORDOR.ecip1099_block());
        let registry = WorkRegistry::new(schedule);
        let (driver, backfill) = link::pair(RequiredBlocks::none());
        let (head, head_rx) = watch::channel(1);
        let queued = Arc::new(Mutex::new(Vec::new()));
        let sink = {
            let queued = queued.clone();
            Box::new(move |block| {
                let mut held = queued.lock().unwrap();
                held.len() < capacity && {
                    held.push(block);
                    true
                }
            })
        };
        let submitter = Submitter::with_sink(
            registry.clone(),
            test_consensus(),
            driver,
            sink,
            head_rx,
            noverify,
        );
        Fixture { submitter, registry, head, queued, backfill, schedule }
    }

    fn work(fixture: &Fixture, number: u64) -> (B256, Header) {
        let header = Header {
            number,
            difficulty: U256::from(DIFFICULTY),
            gas_limit: 5000,
            ..Default::default()
        };
        let block = Block { header: header.clone(), body: Default::default() };
        let work = fixture.registry.insert(Arc::new(RecoveredBlock::new_unhashed(block, vec![])));
        (work.seal_hash, header)
    }

    fn solution(fixture: &Fixture, header: &Header) -> (B64, B256) {
        solve(header, &fixture.schedule, 2)
    }

    #[tokio::test]
    async fn unknown_pow_hash_is_false() {
        let f = fixture(false, 8);
        assert!(!f.submitter.submit(B256::repeat_byte(1), B64::ZERO, B256::ZERO).await);
        assert!(f.queued.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn wrong_nonce_is_false() {
        let f = fixture(false, 8);
        let (pow, header) = work(&f, 1);
        let (nonce, mix) = solution(&f, &header);
        let wrong = B64::from((u64::from_be_bytes(nonce.0) ^ 1).to_be_bytes());
        // A flipped nonce with the old mix hash fails the mix check whatever the target says.
        assert!(!f.submitter.submit(pow, wrong, mix).await);
        assert!(f.queued.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn valid_solution_is_true_and_queued() {
        let f = fixture(false, 8);
        let (pow, header) = work(&f, 1);
        let (nonce, mix) = solution(&f, &header);
        assert!(f.submitter.submit(pow, nonce, mix).await);
        let queued = f.queued.lock().unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!((queued[0].header().nonce, queued[0].header().mix_hash), (nonce, mix));
        assert_eq!(queued[0].header().number(), 1);
    }

    #[tokio::test]
    async fn too_old_work_is_false() {
        let f = fixture(false, 8);
        let (pow, header) = work(&f, 1);
        let (nonce, mix) = solution(&f, &header);
        // Block 8 is sealed on head 7, seven blocks ahead of the work.
        f.head.send_replace(STALE_THRESHOLD);
        assert!(!f.submitter.submit(pow, nonce, mix).await);
        f.head.send_replace(STALE_THRESHOLD - 1);
        assert!(f.submitter.submit(pow, nonce, mix).await);
    }

    #[tokio::test]
    async fn solution_during_a_backfill_run_is_false() {
        let f = fixture(false, 8);
        let (pow, header) = work(&f, 1);
        let (nonce, mix) = solution(&f, &header);
        let run = f.backfill.begin(PipelineTarget::Sync(B256::repeat_byte(9)));
        assert!(!f.submitter.submit(pow, nonce, mix).await);
        run.finish(None);
        assert!(f.submitter.submit(pow, nonce, mix).await);
    }

    #[tokio::test]
    async fn full_local_queue_is_false() {
        // The real driver queue, held at one block and never drained.
        let schedule = EpochSchedule::new(MORDOR.ecip1099_block());
        let registry = WorkRegistry::new(schedule);
        let (driver, _backfill) = link::pair(RequiredBlocks::none());
        let (blocks, _input) = local::pair(1);
        let (_head, head_rx) = watch::channel(1);
        let submitter =
            Submitter::new(registry.clone(), test_consensus(), driver, blocks, head_rx, false);
        let mut results = Vec::new();
        for number in [1, 2] {
            let header = Header {
                number,
                difficulty: U256::from(DIFFICULTY),
                gas_limit: 5000,
                ..Default::default()
            };
            let block = Block { header: header.clone(), body: Default::default() };
            let pow =
                registry.insert(Arc::new(RecoveredBlock::new_unhashed(block, vec![]))).seal_hash;
            let (nonce, mix) = solve(&header, &schedule, 2);
            results.push(submitter.submit(pow, nonce, mix).await);
        }
        assert_eq!(results, [true, false]);
    }

    #[tokio::test]
    async fn noverify_queues_an_unverified_solution() {
        let f = fixture(true, 8);
        let (pow, _) = work(&f, 1);
        assert!(f.submitter.submit(pow, B64::from([7; 8]), B256::repeat_byte(3)).await);
        assert_eq!(f.queued.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn submissions_are_verified_in_arrival_order() {
        let f = fixture(false, 8);
        // Warms the verifier's cache of the first epoch.
        let (pow, header) = work(&f, 1);
        let (nonce, mix) = solution(&f, &header);
        assert!(f.submitter.submit(pow, nonce, mix).await);
        f.queued.lock().unwrap().clear();
        // The first request needs a cache the verifier has not built, so run concurrently it
        // would finish after the second, whose cache is warm.
        let mut calls = Vec::new();
        for number in [3 * ETHASH_EPOCH_LENGTH, 2] {
            let (pow, header) = work(&f, number);
            let (nonce, mix) = solution(&f, &header);
            calls.push((pow, nonce, mix));
        }
        // `join!` polls in order, and each call queues its request before its first await.
        let (a, b) = tokio::join!(
            f.submitter.submit(calls[0].0, calls[0].1, calls[0].2),
            f.submitter.submit(calls[1].0, calls[1].1, calls[1].2),
        );
        assert!(a && b);
        let numbers: Vec<_> =
            f.queued.lock().unwrap().iter().map(|b| b.header().number()).collect();
        assert_eq!(numbers, [3 * ETHASH_EPOCH_LENGTH, 2]);
    }

    #[tokio::test]
    async fn for_tests_queues_a_verified_solution() {
        let schedule = EpochSchedule::new(MORDOR.ecip1099_block());
        let registry = WorkRegistry::new(schedule);
        let (submitter, queued) = Submitter::for_tests(registry.clone(), false);
        let header = Header {
            number: 1,
            difficulty: U256::from(DIFFICULTY),
            gas_limit: 5000,
            ..Default::default()
        };
        let block = Block { header: header.clone(), body: Default::default() };
        let pow = registry.insert(Arc::new(RecoveredBlock::new_unhashed(block, vec![]))).seal_hash;
        let (nonce, mix) = solve(&header, &schedule, 2);
        assert!(!submitter.submit(pow, B64::ZERO, B256::ZERO).await);
        assert!(submitter.submit(pow, nonce, mix).await);
        assert_eq!(queued.all(), [QueuedSolution { number: 1, nonce, mix_hash: mix }]);
    }

    /// A store stand-in: `ready` decides whether the dataset exists; its items come from the
    /// epoch cache, which is what a generated dataset holds.
    #[derive(Debug, Default)]
    struct FakeDatasets {
        ready: bool,
        generated: Mutex<Vec<CacheEpoch>>,
        reads: Arc<AtomicUsize>,
    }

    #[derive(Debug)]
    struct CacheItems {
        cache: Arc<Vec<u8>>,
        reads: Arc<AtomicUsize>,
    }

    impl DatasetLookup for CacheItems {
        fn item(&self, index: u32) -> [u32; 16] {
            self.reads.fetch_add(1, Ordering::Relaxed);
            CacheLookup(&self.cache).item(index)
        }
    }

    static EPOCH_0_CACHE: LazyLock<Arc<Vec<u8>>> = LazyLock::new(|| Arc::new(make_cache(EPOCH_0)));
    const EPOCH_0: CacheEpoch = CacheEpoch { epoch: 0, epoch_length: ETHASH_EPOCH_LENGTH };
    const EPOCH_1: CacheEpoch = CacheEpoch { epoch: 1, epoch_length: ETHASH_EPOCH_LENGTH };

    impl Datasets for FakeDatasets {
        fn epoch(&self, block_number: u64) -> CacheEpoch {
            EpochSchedule::new(MORDOR.ecip1099_block()).cache_epoch(block_number)
        }

        fn next_epoch(&self, epoch: CacheEpoch) -> CacheEpoch {
            EpochSchedule::new(MORDOR.ecip1099_block())
                .cache_epoch((epoch.epoch + 1) * epoch.epoch_length)
        }

        fn get(&self, epoch: CacheEpoch) -> Option<(usize, FullDataset)> {
            assert_eq!(epoch, EPOCH_0);
            self.ready.then(|| {
                let items = CacheItems { cache: EPOCH_0_CACHE.clone(), reads: self.reads.clone() };
                (dataset_size(0), Arc::new(items) as FullDataset)
            })
        }

        fn generate(&self, epoch: CacheEpoch) {
            self.generated.lock().unwrap().push(epoch);
        }
    }

    #[tokio::test]
    async fn submission_uses_the_dataset_when_ready() {
        // A real store over an all-zero epoch-0 file, sparse so nothing near 1 GiB is written:
        // only a seal found over those items can pass, so the light solution must fail.
        // Epoch 1's file is there too, so the next-epoch request loads it instead of generating.
        let dir = tempfile::tempdir().unwrap();
        for epoch in [0, 1] {
            let name = file_name(epoch, seed_hash(epoch, ETHASH_EPOCH_LENGTH));
            let file = std::fs::File::create(dir.path().join(name)).unwrap();
            (&file).write_all(&MAGIC).unwrap();
            file.set_len((MAGIC.len() + dataset_size(epoch)) as u64).unwrap();
        }
        let mut f = fixture(false, 8);
        let store = DatasetStore::new(dir.path(), 1, 1, f.schedule);
        f.submitter = f.submitter.with_dataset(store.clone());

        let (pow, header) = work(&f, 1);
        let dataset = store.get(EPOCH_0).expect("the zero file loads");
        let nonce = (0u64..)
            .find(|&nonce| {
                let (_, result) = hashimoto_full(pow, nonce, dataset.full_size(), &*dataset);
                meets_target(U256::from_be_bytes(result.0), header.difficulty)
            })
            .unwrap();
        let (mix, _) = hashimoto_full(pow, nonce, dataset.full_size(), &*dataset);
        let (light_nonce, light_mix) = solution(&f, &header);

        assert!(!f.submitter.submit(pow, light_nonce, light_mix).await);
        assert!(f.submitter.submit(pow, B64::from(nonce.to_be_bytes()), mix).await);
        assert_eq!(f.queued.lock().unwrap()[0].header().mix_hash, mix);
    }

    #[tokio::test]
    async fn submission_falls_back_to_the_cache_and_starts_generation() {
        let mut f = fixture(false, 8);
        let datasets = Arc::new(FakeDatasets::default());
        f.submitter = f.submitter.with_datasets(datasets.clone());
        let (pow, header) = work(&f, 1);
        let (nonce, mix) = solution(&f, &header);
        assert!(f.submitter.submit(pow, nonce, mix).await);
        assert_eq!(*datasets.generated.lock().unwrap(), [EPOCH_0]);
        assert_eq!(datasets.reads.load(Ordering::Relaxed), 0);
        // The fallback refuses what the cache refuses.
        assert!(!f.submitter.submit(pow, nonce, B256::repeat_byte(1)).await);
        assert_eq!(f.queued.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn dataset_and_cache_verification_agree() {
        let f = fixture(false, 8);
        let datasets = FakeDatasets { ready: true, ..Default::default() };
        let consensus = test_consensus();
        let (pow, header) = work(&f, 1);
        let template = f.registry.get(&pow).unwrap();
        let (nonce, mix) = solution(&f, &header);
        // A nonce whose mix hash is right but whose result misses the target.
        let (missed, missed_mix) = (0u64..)
            .map(|n| (n, hashimoto_light(pow, n, dataset_size(0), &EPOCH_0_CACHE)))
            .find(|(_, (_, result))| {
                !meets_target(U256::from_be_bytes(result.0), header.difficulty)
            })
            .map(|(n, (mix, _))| (B64::from(n.to_be_bytes()), mix))
            .unwrap();
        let flipped = B64::from((u64::from_be_bytes(nonce.0) ^ 1).to_be_bytes());
        let cases = [(nonce, mix), (flipped, mix), (nonce, B256::ZERO), (missed, missed_mix)];

        let verdicts = |datasets: Option<&dyn Datasets>| {
            cases
                .iter()
                .map(|&(nonce, mix)| {
                    seal(&template, nonce, mix, &consensus, datasets, false)
                        .map(|block| block.hash())
                        .map_err(|err| err.to_string())
                })
                .collect::<Vec<_>>()
        };
        let full = verdicts(Some(&datasets));
        assert!(datasets.reads.load(Ordering::Relaxed) > 0);
        // A ready dataset asks for the next epoch's and nothing else.
        let generated = datasets.generated.lock().unwrap();
        assert!(!generated.is_empty() && generated.iter().all(|e| *e == EPOCH_1));
        drop(generated);
        let light = verdicts(None);
        assert_eq!(full, light);
        assert!(full[0].is_ok());
        assert!(full[1..].iter().all(Result::is_err));
        assert!(full[3].as_ref().unwrap_err().contains("exceeds target"), "{:?}", full[3]);
    }
}

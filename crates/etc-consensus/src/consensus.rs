//! The [`EtcConsensus`] implementation of Reth's consensus traits, the seal-check policy and the
//! ETC-specific consensus errors.

use crate::{
    difficulty::{calculate_difficulty, DifficultyParams},
    etchash::{EpochSchedule, EtchashVerifier, SealError},
    required::RequiredBlocks,
    shim::ancestors::{AncestorBlock, AncestorLookup, RecentBlocks, RECENT_BLOCKS},
    uncles::{
        validate_uncles, validate_uncles_basic, UncleAncestry, UncleError, MAX_UNCLES,
        MAX_UNCLE_DEPTH,
    },
};
use alloy_consensus::{
    constants::MAXIMUM_EXTRA_DATA_SIZE, crypto::SECP256K1N_HALF, BlockHeader as _, Header,
    Transaction as _, TxReceipt,
};
use alloy_eips::merge::ALLOWED_FUTURE_BLOCK_TIME_SECONDS;
use alloy_primitives::{Address, Bloom, B256, U256};
use etc_chainspec::{EtcHardfork, EtcHardforks};
use parking_lot::Mutex;
use reth_chainspec::EthChainSpec;
use reth_consensus::{
    Consensus, ConsensusError, FullConsensus, HeaderConsensusError, HeaderValidator,
    ReceiptRootBloom, TransactionRoot,
};
use reth_consensus_common::validation::{
    validate_against_parent_gas_limit, validate_against_parent_hash_number,
    validate_against_parent_timestamp, validate_block_pre_execution_with_tx_root,
    validate_body_against_header, validate_header_extra_data, validate_header_gas,
};
use reth_ethereum_consensus::validate_block_post_execution;
use reth_ethereum_primitives::{Block, BlockBody, EthPrimitives, Receipt};
use reth_execution_types::BlockExecutionResult;
use reth_primitives_traits::{GotExpected, RecoveredBlock, SealedBlock, SealedHeader};
use std::{
    collections::VecDeque,
    fmt::Debug,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, OnceLock,
    },
    time::{SystemTime, UNIX_EPOCH},
};
use tracing::{debug, warn};

/// Number of epoch caches [`EtcConsensus`] keeps in memory by default.
pub const DEFAULT_EPOCH_CACHES: usize = 3;

/// How far ahead of the clock a block may be and still be held until its time.
pub const MAX_QUEUED_FUTURE_BLOCK_TIME_SECONDS: u64 = 30;

/// Whether the receipts-root warning was logged: for a validated block, for a mined one.
static RECEIPTS_ROOT_WARNED: [AtomicBool; 2] = [AtomicBool::new(false), AtomicBool::new(false)];

/// How many of the node's own blocks [`EtcConsensus::exempt_own_block`] remembers.
const OWN_BLOCKS: usize = 8;

/// When to verify Etchash seals. Every other rule, the difficulty included, always runs; a seal
/// costs about a millisecond and a new epoch cache seconds. See "Seal check policy".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealCheckPolicy {
    /// Verify every seal.
    Full,
    /// Verify one seal every `interval` blocks below `full_from`, and every seal from there on.
    Sampled {
        /// Sampling interval in blocks.
        interval: u64,
        /// Block number from which every seal is verified.
        full_from: u64,
    },
    /// Verify no seal, block 0 included: for fixtures built without proof of work. Tests only.
    #[cfg(any(test, feature = "test-utils"))]
    Off,
}

impl SealCheckPolicy {
    /// Returns `true` if the seal of block `number` must be verified.
    pub const fn should_check(&self, number: u64) -> bool {
        match *self {
            Self::Full => true,
            Self::Sampled { interval, full_from } => {
                number >= full_from || interval == 0 || number.is_multiple_of(interval)
            }
            #[cfg(any(test, feature = "test-utils"))]
            Self::Off => false,
        }
    }
}

/// Errors specific to Ethereum Classic consensus, carried inside [`ConsensusError::Other`].
#[derive(Debug, Clone, thiserror::Error)]
pub enum EtcConsensusError {
    /// A header before Wasp carries an EIP-1559 base fee.
    #[error("base fee is not allowed before Wasp")]
    BaseFeeUnexpected,
    /// A proof-of-work header has zero difficulty.
    #[error("difficulty is zero")]
    ZeroDifficulty,
    /// The header difficulty does not follow from its parent.
    #[error("invalid difficulty: got {got}, expected {expected}")]
    DifficultyMismatch {
        /// Difficulty in the header.
        got: U256,
        /// Difficulty computed from the parent.
        expected: U256,
    },
    /// The header is at a required height but has the wrong hash: a chain spec pin, the
    /// release checkpoint or one of the operator's required blocks.
    #[error("block {number} must have hash {expected}, got {got}")]
    RequiredBlockHashMismatch {
        /// Block number.
        number: u64,
        /// Required hash.
        expected: B256,
        /// Header hash.
        got: B256,
    },
    /// Etchash seal verification failed.
    #[error(transparent)]
    Seal(#[from] SealError),
    /// Uncle validation failed.
    #[error(transparent)]
    Uncle(#[from] UncleError),
    /// An uncle header breaks the header rules (fields, gas, timestamp, difficulty or seal).
    #[error("invalid uncle header {hash}: {source}")]
    UncleHeader {
        /// Uncle hash.
        hash: B256,
        /// The header rule the uncle breaks.
        #[source]
        source: Box<ConsensusError>,
    },
    /// A legacy transaction carries a chain id (EIP-155) in a block before Die Hard. The
    /// sender is recovered with the Homestead signer there, which rejects the signature.
    #[error("transaction {hash} is replay protected (chain id {chain_id}) before Die Hard")]
    ProtectedTransactionBeforeDieHard {
        /// Transaction hash.
        hash: B256,
        /// Chain id of the signature.
        chain_id: u64,
    },
    /// A transaction signature has `s` above half the curve order, invalid from Homestead
    /// (EIP-2). The pipeline's sender recovery does not enforce it, so post-execution validation
    /// does; the engine refuses it earlier, when it recovers the senders.
    #[error("transaction {hash} has an invalid signature: s is above secp256k1n/2")]
    HighSSignature {
        /// Transaction hash.
        hash: B256,
    },
    /// The ancestors needed for the uncle rules of `block` were found neither in the cache of
    /// validated blocks nor in the database. Transient (`is_transient_error`): the block is
    /// neither accepted nor cached as invalid.
    #[error("ancestor {missing} needed for the uncles of block {block} is unavailable")]
    UncleAncestorsUnavailable {
        /// Hash of the block whose uncles could not be checked.
        block: B256,
        /// Hash of the first ancestor that could not be found.
        missing: B256,
    },
}

impl From<EtcConsensusError> for ConsensusError {
    fn from(err: EtcConsensusError) -> Self {
        Self::other(err)
    }
}

/// Ethereum Classic proof-of-work consensus: the header, body and post-execution checks of the
/// ethash engine on top of Reth's stateless helpers, rejecting every post-merge header field. One
/// instance is shared by the node's consensus component and the network block import, so the
/// epoch caches are built once.
///
/// The checks are synchronous and block for seconds (an epoch cache build): call them from a
/// blocking thread. `validate_header` also holds a header to the [`RequiredBlocks`] the instance
/// was built with.
#[derive(Debug, Clone)]
pub struct EtcConsensus<C> {
    chain_spec: Arc<C>,
    /// The blocks every header must agree with.
    required: RequiredBlocks,
    difficulty: DifficultyParams,
    etchash: Arc<EtchashVerifier>,
    seal_policy: SealCheckPolicy,
    /// Blocks that passed post-execution validation recently, the ancestor source for side
    /// branches. Locked for one map operation at a time, never while the database lookup runs.
    recent: Arc<Mutex<RecentBlocks>>,
    /// Database lookup of canonical ancestors, installed once by the node.
    ancestors: Arc<OnceLock<AncestorLookup>>,
    /// The node's own sealed blocks, which skip the future-timestamp check.
    own_blocks: Arc<Mutex<VecDeque<B256>>>,
    /// Whether [`Self::validate_content`] is skipped, see [`Self::without_content_rules`].
    #[cfg(any(test, feature = "test-utils"))]
    skip_content: bool,
}

impl<C: EthChainSpec<Header = Header> + EtcHardforks> EtcConsensus<C> {
    /// Creates an instance that verifies every seal and requires what the chain spec alone gives
    /// ([`RequiredBlocks::of_chain_spec`]); the node uses [`Self::with_required`].
    ///
    /// # Panics
    ///
    /// If the chain spec contradicts itself (two hashes for one number, or a pin at block 0 that
    /// is not the genesis hash).
    pub fn new(chain_spec: Arc<C>) -> Self {
        let required = RequiredBlocks::of_chain_spec(&*chain_spec)
            .unwrap_or_else(|err| panic!("the chain spec requires contradicting blocks: {err}"));
        Self::with_required(chain_spec, required)
    }

    /// Creates a consensus instance that verifies every seal and holds every header to `required`
    /// instead of the set of the chain spec alone.
    pub fn with_required(chain_spec: Arc<C>, required: RequiredBlocks) -> Self {
        let difficulty = DifficultyParams::from_chain_spec(&*chain_spec);
        let schedule = EpochSchedule::new(chain_spec.ecip1099_block());
        Self {
            chain_spec,
            required,
            difficulty,
            etchash: Arc::new(EtchashVerifier::new(schedule, DEFAULT_EPOCH_CACHES)),
            seal_policy: SealCheckPolicy::Full,
            recent: Arc::new(Mutex::new(RecentBlocks::new(RECENT_BLOCKS))),
            ancestors: Arc::new(OnceLock::new()),
            own_blocks: Arc::default(),
            #[cfg(any(test, feature = "test-utils"))]
            skip_content: false,
        }
    }

    /// This consensus without the rules of a block's own content (signatures, chain ids, uncles):
    /// a node that holds and serves blocks every other node refuses. Tests only.
    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub const fn without_content_rules(mut self) -> Self {
        self.skip_content = true;
        self
    }

    /// Installs the lookup of canonical ancestors, which enables the ancestry-dependent uncle
    /// rules in post-execution validation. All clones of this instance share it. Only the first
    /// call has an effect.
    pub fn set_ancestor_lookup(&self, lookup: AncestorLookup) {
        // Ignored on purpose: one node has one provider.
        let _ = self.ancestors.set(lookup);
    }

    /// Sets the seal verification policy.
    pub const fn with_seal_policy(mut self, policy: SealCheckPolicy) -> Self {
        self.seal_policy = policy;
        self
    }

    /// Returns the chain spec.
    pub const fn chain_spec(&self) -> &Arc<C> {
        &self.chain_spec
    }

    /// The blocks `validate_header` holds every header to: the one set of the node, from which the
    /// driver takes the blocks it enforces.
    pub const fn required_blocks(&self) -> &RequiredBlocks {
        &self.required
    }

    /// A clone (sharing caches, validated blocks and ancestor lookup) whose `validate_header`
    /// skips the required blocks, for the driver's ancestor fetch, which judges them itself (see
    /// `docs/architecture/sync.md`, "One treatment").
    pub fn without_required_blocks(&self) -> Self {
        Self {
            chain_spec: self.chain_spec.clone(),
            required: RequiredBlocks::none(),
            difficulty: self.difficulty,
            etchash: self.etchash.clone(),
            seal_policy: self.seal_policy,
            recent: self.recent.clone(),
            ancestors: self.ancestors.clone(),
            own_blocks: self.own_blocks.clone(),
            #[cfg(any(test, feature = "test-utils"))]
            skip_content: self.skip_content,
        }
    }

    /// Warns, once per process for validated blocks and once for mined ones, when `number` is
    /// before Atlantis: the receipts root cannot be verified or built as the network expects.
    pub fn warn_pre_atlantis_receipts(&self, number: u64, mined: bool) {
        if self.chain_spec.is_byzantium_active_at_block(number) ||
            RECEIPTS_ROOT_WARNED[usize::from(mined)].swap(true, Ordering::Relaxed)
        {
            return;
        }
        if mined {
            warn!(
                target: "etc::consensus",
                number,
                "Mining before Atlantis: the receipts root commits to statuses, not post-state \
                 roots, so the rest of the network rejects a block with transactions"
            );
        } else {
            warn!(
                target: "etc::consensus",
                number,
                "The receipts root of blocks before Atlantis is not verified"
            );
        }
    }

    /// Computes the difficulty the child of `parent` must have at `timestamp`.
    pub fn next_difficulty(&self, parent: &Header, timestamp: u64) -> U256 {
        calculate_difficulty(&self.difficulty, parent, timestamp)
    }

    /// Verifies the Etchash seal of `header` whatever the seal policy, for a solution submitted to
    /// this node. Blocks about a millisecond with the epoch cache, seconds without: call it from a
    /// blocking thread.
    pub fn verify_seal(&self, header: &Header) -> Result<(), EtcConsensusError> {
        self.etchash.verify_seal(header).map_err(EtcConsensusError::from)
    }

    /// Exempts the block `hash`, sealed by this node, from the future-timestamp check of every
    /// clone: the node keeps its own block whatever its clock says. The last `OWN_BLOCKS` stay.
    pub fn exempt_own_block(&self, hash: B256) {
        let mut own = self.own_blocks.lock();
        if own.len() == OWN_BLOCKS {
            own.pop_front();
        }
        own.push_back(hash);
    }

    /// Builds the epoch cache of `block_number` in the verifier every clone of this instance
    /// shares, so the first [`Self::verify_seal`] of that epoch does not wait for it. Blocks for
    /// seconds on a miss: call it from a blocking thread.
    pub fn warm_seal_cache(&self, block_number: u64) {
        self.etchash.cache(block_number);
    }

    /// The stateless header rules shared by block headers and uncle headers (fields, extra data,
    /// gas, timestamp, difficulty, seal), without the required blocks: an uncle at a required
    /// height legitimately has another hash. `skip_clock` skips the future-timestamp check.
    fn validate_header_rules(
        &self,
        header: &Header,
        skip_clock: bool,
    ) -> Result<(), ConsensusError> {
        let wasp = self.chain_spec.is_wasp_active_at_block(header.number);
        validate_header_without_seal_inner(header, wasp, skip_clock)?;
        self.check_seal(header)
    }

    /// Verifies the seal of `header` if the seal policy asks for it.
    fn check_seal(&self, header: &Header) -> Result<(), ConsensusError> {
        if self.seal_policy.should_check(header.number) {
            #[cfg(test)]
            SEALS_CHECKED.with(|count| count.set(count.get() + 1));
            self.etchash.verify_seal(header).map_err(EtcConsensusError::from)?;
        }
        Ok(())
    }
}

// Seals `EtcConsensus::check_seal` verified on this thread, for tests of the check order.
#[cfg(test)]
thread_local! {
    static SEALS_CHECKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The error of `validate_header_range` for `err` at `header`, a failure of its link to `parent`
/// when given, of its own rules otherwise. `HeaderConsensusError` has no public constructor, so
/// Reth's own default `validate_header_range` makes it, over a validator that fails the one check.
pub fn header_range_error(
    err: ConsensusError,
    header: &SealedHeader<Header>,
    parent: Option<&SealedHeader<Header>>,
) -> HeaderConsensusError<Header> {
    /// Passes every check but the one `err` stands for.
    #[derive(Debug)]
    struct Failing {
        err: ConsensusError,
        in_link: bool,
    }
    impl HeaderValidator<Header> for Failing {
        fn validate_header(&self, _: &SealedHeader<Header>) -> Result<(), ConsensusError> {
            if self.in_link {
                Ok(())
            } else {
                Err(self.err.clone())
            }
        }
        fn validate_header_against_parent(
            &self,
            _: &SealedHeader<Header>,
            _: &SealedHeader<Header>,
        ) -> Result<(), ConsensusError> {
            if self.in_link {
                Err(self.err.clone())
            } else {
                Ok(())
            }
        }
    }
    let failing = Failing { err, in_link: parent.is_some() };
    let range: Vec<_> = parent.into_iter().chain([header]).cloned().collect();
    failing.validate_header_range(&range).expect_err("the validator fails the one check")
}

/// The header rules that need no seal, for a block header of `chain_spec`: fields, extra data,
/// gas, timestamp and a non-zero difficulty. Cheap enough to hold a header to before its parent
/// is known, so a peer cannot make the node keep headers that break them.
pub fn validate_header_without_seal(
    header: &Header,
    chain_spec: &impl EtcHardforks,
) -> Result<(), ConsensusError> {
    let wasp = chain_spec.is_wasp_active_at_block(header.number);
    validate_header_without_seal_inner(header, wasp, false)
}

fn validate_header_without_seal_inner(
    header: &Header,
    wasp: bool,
    skip_clock: bool,
) -> Result<(), ConsensusError> {
    validate_pow_header_fields(header, wasp)?;
    validate_header_extra_data(header, MAXIMUM_EXTRA_DATA_SIZE)?;
    validate_header_gas(header)?;

    if !skip_clock {
        let present_timestamp =
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        if header.timestamp > present_timestamp + ALLOWED_FUTURE_BLOCK_TIME_SECONDS {
            return Err(ConsensusError::TimestampIsInFuture {
                timestamp: header.timestamp,
                present_timestamp,
            });
        }
    }

    // `verify_seal` rejects it too, but a sampled policy skips the seal.
    if header.difficulty.is_zero() {
        return Err(EtcConsensusError::ZeroDifficulty.into());
    }
    Ok(())
}

/// Rejects every header field introduced after London, and the base fee before Wasp. From Wasp
/// the base fee is zero in every header, the first included (ECIP-1131).
fn validate_pow_header_fields(header: &Header, wasp: bool) -> Result<(), ConsensusError> {
    match (wasp, header.base_fee_per_gas) {
        (false, Some(_)) => return Err(EtcConsensusError::BaseFeeUnexpected.into()),
        (true, None) => return Err(ConsensusError::BaseFeeMissing),
        (true, Some(got)) if got != 0 => {
            return Err(ConsensusError::BaseFeeDiff(GotExpected { got, expected: 0 }))
        }
        _ => {}
    }
    if header.withdrawals_root.is_some() {
        return Err(ConsensusError::WithdrawalsRootUnexpected);
    }
    if header.blob_gas_used.is_some() {
        return Err(ConsensusError::BlobGasUsedUnexpected);
    }
    if header.excess_blob_gas.is_some() {
        return Err(ConsensusError::ExcessBlobGasUnexpected);
    }
    if header.parent_beacon_block_root.is_some() {
        return Err(ConsensusError::ParentBeaconBlockRootUnexpected);
    }
    if header.requests_hash.is_some() {
        return Err(ConsensusError::RequestsHashUnexpected);
    }
    if header.block_access_list_hash.is_some() {
        return Err(ConsensusError::BlockAccessListHashUnexpected);
    }
    if header.slot_number.is_some() {
        return Err(ConsensusError::SlotNumberUnexpected);
    }
    Ok(())
}

impl<C> EtcConsensus<C>
where
    C: EthChainSpec<Header = Header> + EtcHardforks + Debug + Send + Sync,
{
    /// `validate_header` without the clock: for a block held until its time (seal still checked).
    pub fn validate_header_ignoring_clock(
        &self,
        header: &SealedHeader<Header>,
    ) -> Result<(), ConsensusError> {
        self.validate_header_with(header, true)
    }

    fn validate_header_with(
        &self,
        header: &SealedHeader<Header>,
        skip_clock: bool,
    ) -> Result<(), ConsensusError> {
        self.validate_header_seal_free(header, skip_clock)?;
        self.check_seal(header.header())
    }

    /// `validate_header_with` without the seal: the required blocks and the seal-free rules.
    fn validate_header_seal_free(
        &self,
        header: &SealedHeader<Header>,
        skip_clock: bool,
    ) -> Result<(), ConsensusError> {
        // First, because it is a map lookup against a seal check that may build a cache.
        if let Some(expected) = self.required.excludes(header.number(), header.hash()) {
            return Err(EtcConsensusError::RequiredBlockHashMismatch {
                number: header.number(),
                expected,
                got: header.hash(),
            }
            .into());
        }
        let wasp = self.chain_spec.is_wasp_active_at_block(header.number());
        validate_header_without_seal_inner(header.header(), wasp, skip_clock)
    }
}

impl<C> HeaderValidator<Header> for EtcConsensus<C>
where
    C: EthChainSpec<Header = Header> + EtcHardforks + Debug + Send + Sync,
{
    fn validate_header(&self, header: &SealedHeader<Header>) -> Result<(), ConsensusError> {
        let own = self.own_blocks.lock().contains(&header.hash());
        self.validate_header_with(header, own)
    }

    fn validate_header_against_parent(
        &self,
        header: &SealedHeader<Header>,
        parent: &SealedHeader<Header>,
    ) -> Result<(), ConsensusError> {
        validate_against_parent_hash_number(header.header(), parent)?;
        validate_against_parent_timestamp(header.header(), parent.header())?;
        // The `parent / 1024` bound and 5000 minimum; London (Wasp) has an elasticity of 1, so the
        // limit is not doubled at its block (ECIP-1131).
        validate_against_parent_gas_limit(header, parent, &*self.chain_spec)?;

        let expected = self.next_difficulty(parent.header(), header.timestamp());
        if header.difficulty() != expected {
            return Err(EtcConsensusError::DifficultyMismatch {
                got: header.difficulty(),
                expected,
            }
            .into());
        }
        Ok(())
    }

    /// Seals last: the downloader checks only the count and the top hash of a range, so a peer can
    /// forge the lower headers. The parent links fix their numbers; only then may a seal build the
    /// cache of an epoch.
    fn validate_header_range(
        &self,
        headers: &[SealedHeader<Header>],
    ) -> Result<(), HeaderConsensusError<Header>> {
        for header in headers {
            let own = self.own_blocks.lock().contains(&header.hash());
            self.validate_header_seal_free(header, own)
                .map_err(|err| header_range_error(err, header, None))?;
        }
        for pair in headers.windows(2) {
            self.validate_header_against_parent(&pair[1], &pair[0])
                .map_err(|err| header_range_error(err, &pair[1], Some(&pair[0])))?;
        }
        // Sequential: the crate has no thread pool, and a range seldom has more than a seal's
        // worth of work per header.
        for header in headers {
            self.check_seal(header.header())
                .map_err(|err| header_range_error(err, header, None))?;
        }
        Ok(())
    }
}

impl<C> EtcConsensus<C>
where
    C: EthChainSpec<Header = Header> + EtcHardforks + Debug + Send + Sync,
{
    /// Returns the block with `hash` from the cache of validated blocks, else from the
    /// installed lookup. The cache lock is released before the lookup runs.
    fn ancestor(&self, hash: B256) -> Option<AncestorBlock> {
        let cached = self.recent.lock().get(&hash);
        if cached.is_some() {
            return cached;
        }
        self.ancestors.get().and_then(|lookup| lookup.get(hash))
    }

    /// Collects the `MAX_UNCLE_DEPTH + 1` nearest ancestors of `block` (fewer if block 0 comes
    /// first), most recent first, with the hashes of their uncles. `Err` is the first ancestor
    /// that cannot be found.
    fn uncle_ancestry(&self, block: &SealedHeader<Header>) -> Result<UncleAncestry, B256> {
        if block.number() == 0 {
            return Ok(UncleAncestry::default());
        }
        self.uncle_ancestry_from(block.parent_hash())
    }

    /// [`Self::uncle_ancestry`] of a child of `parent`, which need not exist yet (a block being
    /// built) nor be canonical: the walk reads both ancestor sources from `parent` itself.
    fn uncle_ancestry_from(&self, parent: B256) -> Result<UncleAncestry, B256> {
        let wanted = MAX_UNCLE_DEPTH as usize + 1;
        let mut ancestry = UncleAncestry::default();
        let mut next = parent;
        while ancestry.ancestors.len() < wanted {
            let Some((header, ommers)) = self.ancestor(next) else { return Err(next) };
            ancestry.included_uncles.extend(ommers.iter().map(Header::hash_slow));
            next = header.parent_hash();
            let genesis = header.number() == 0;
            ancestry.ancestors.push(header);
            if genesis {
                break;
            }
        }
        Ok(ancestry)
    }

    /// The hash of the first ancestor the uncle rules of `block` need and cannot find, `None` when
    /// the rules can run. Lets the driver hold a block back instead of learning it from an
    /// `INVALID` answer. Reads the database (up to eight point reads): call it from a blocking
    /// thread.
    pub fn missing_uncle_ancestor(&self, block: &SealedBlock<Block>) -> Option<B256> {
        if block.body().ommers.is_empty() || self.ancestors.get().is_none() {
            return None;
        }
        self.uncle_ancestry(block.sealed_header()).err()
    }

    /// The rules of the block's own content that need neither state nor ancestry: no chain id
    /// before Die Hard, low-s signatures from Homestead, the context-free uncle rules and each
    /// uncle's header rules, seal included.
    fn validate_content(&self, header: &Header, body: &BlockBody) -> Result<(), ConsensusError> {
        #[cfg(any(test, feature = "test-utils"))]
        if self.skip_content {
            return Ok(());
        }
        // Not in the EVM: its handler also serves `eth_call`, whose requests carry a chain id.
        if !self.chain_spec.is_etc_fork_active_at_block(EtcHardfork::DieHard, header.number) {
            let txs = body.transactions.iter();
            if let Some((hash, chain_id)) =
                txs.filter(|tx| tx.is_legacy()).find_map(|tx| Some((*tx.tx_hash(), tx.chain_id()?)))
            {
                return Err(
                    EtcConsensusError::ProtectedTransactionBeforeDieHard { hash, chain_id }.into()
                );
            }
        }
        // Every transaction type, as the reference checks it in sender recovery. The pipeline
        // recovers senders unchecked, so this cannot be left to sender recovery.
        if self.chain_spec.is_homestead_active_at_block(header.number) {
            let mut txs = body.transactions.iter();
            if let Some(tx) = txs.find(|tx| tx.signature().s() > SECP256K1N_HALF) {
                return Err(EtcConsensusError::HighSSignature { hash: *tx.tx_hash() }.into());
            }
        }
        // First, so an uncle's seal is checked at most `MAX_UNCLE_DEPTH` below the block.
        let uncles = &body.ommers;
        let hashes = validate_uncles_basic(header, uncles).map_err(EtcConsensusError::from)?;
        for (uncle, hash) in uncles.iter().zip(hashes) {
            self.validate_header_rules(uncle, true)
                .map_err(|err| EtcConsensusError::UncleHeader { hash, source: Box::new(err) })?;
        }
        Ok(())
    }

    /// The uncle rules that need the block's ancestry: the context
    /// rules of [`validate_uncles`] and, for each uncle, the header rules against its parent.
    /// Skipped for a block without uncles and when no [`AncestorLookup`] is installed.
    fn validate_uncle_ancestry(&self, block: &RecoveredBlock<Block>) -> Result<(), ConsensusError> {
        let uncles = &block.body().ommers;
        if uncles.is_empty() || self.ancestors.get().is_none() {
            return Ok(());
        }
        let header = block.clone_sealed_header();
        let ancestry = self.uncle_ancestry(&header).map_err(|missing| {
            warn!(
                target: "etc::consensus",
                block = %header.hash(),
                number = header.number(),
                %missing,
                "Ancestors for the uncle rules are unavailable, block cannot be validated yet"
            );
            EtcConsensusError::UncleAncestorsUnavailable { block: header.hash(), missing }
        })?;
        self.validate_uncles_in_ancestry(&header, uncles, &ancestry)
    }

    /// The context rules of [`validate_uncles`] and, for each uncle, the header rules against its
    /// parent: what post-execution validation and [`Self::select_uncles`] both hold uncles to.
    fn validate_uncles_in_ancestry(
        &self,
        header: &SealedHeader<Header>,
        uncles: &[Header],
        ancestry: &UncleAncestry,
    ) -> Result<(), ConsensusError> {
        validate_uncles(header, uncles, ancestry).map_err(EtcConsensusError::from)?;

        for uncle in uncles {
            let hash = uncle.hash_slow();
            // `validate_uncles` already checked that the parent is one of the ancestors.
            let Some(parent) = ancestry.ancestors.iter().find(|a| a.hash() == uncle.parent_hash)
            else {
                return Err(EtcConsensusError::Uncle(UncleError::Dangling {
                    hash,
                    parent: uncle.parent_hash,
                })
                .into());
            };
            self.validate_header_against_parent(&SealedHeader::new(uncle.clone(), hash), parent)
                .map_err(|err| EtcConsensusError::UncleHeader { hash, source: Box::new(err) })?;
        }
        Ok(())
    }

    /// The uncles of a new block on `parent` (at most [`MAX_UNCLES`]): `etherbase`'s candidates
    /// first, each kept only if the block's rules still pass; depth 7 or more is dropped, a
    /// missing ancestor gives none. Blocks: call it from a blocking thread.
    pub fn select_uncles(
        &self,
        parent: &SealedHeader<Header>,
        candidates: impl IntoIterator<Item = SealedHeader<Header>>,
        etherbase: Option<Address>,
    ) -> Vec<Header> {
        let number = parent.number() + 1;
        let (mut ours, mut theirs): (Vec<_>, Vec<_>) = candidates
            .into_iter()
            .filter(|candidate| candidate.number().saturating_add(MAX_UNCLE_DEPTH + 1) > number)
            .partition(|candidate| Some(candidate.beneficiary()) == etherbase);
        if ours.is_empty() && theirs.is_empty() {
            return Vec::new();
        }
        ours.append(&mut theirs);

        let ancestry = match self.uncle_ancestry_from(parent.hash()) {
            Ok(ancestry) => ancestry,
            Err(missing) => {
                debug!(
                    target: "etc::consensus",
                    parent = %parent.hash(),
                    %missing,
                    "Ancestors for uncle selection are unavailable, building without uncles"
                );
                return Vec::new();
            }
        };
        // Only the number, the parent hash and a hash no candidate has matter to the uncle rules.
        let block = SealedHeader::new(
            Header { number, parent_hash: parent.hash(), ..Default::default() },
            B256::ZERO,
        );

        let mut uncles = Vec::with_capacity(MAX_UNCLES);
        for candidate in ours {
            if uncles.len() == MAX_UNCLES {
                break;
            }
            if self.validate_header_rules(candidate.header(), true).is_err() {
                continue;
            }
            uncles.push(candidate.into_header());
            if self.validate_uncles_in_ancestry(&block, &uncles, &ancestry).is_err() {
                uncles.pop();
            }
        }
        uncles
    }
}

impl<C> Consensus<Block> for EtcConsensus<C>
where
    C: EthChainSpec<Header = Header> + EtcHardforks + Debug + Send + Sync,
{
    fn validate_body_against_header(
        &self,
        body: &BlockBody,
        header: &SealedHeader<Header>,
    ) -> Result<(), ConsensusError> {
        validate_body_against_header(body, header.header())
    }

    fn validate_block_pre_execution(
        &self,
        block: &SealedBlock<Block>,
    ) -> Result<(), ConsensusError> {
        self.validate_block_pre_execution_with_tx_root(block, None)
    }

    fn validate_block_pre_execution_with_tx_root(
        &self,
        block: &SealedBlock<Block>,
        transaction_root: Option<TransactionRoot>,
    ) -> Result<(), ConsensusError> {
        // Only what another delivery could fix: the body is the header's. Reth's bodies downloader
        // retries an error here for ever, so the block rules wait for post-execution.
        validate_block_pre_execution_with_tx_root(block, &*self.chain_spec, transaction_root)
    }

    fn is_transient_error(&self, error: &ConsensusError) -> bool {
        match error {
            ConsensusError::TimestampIsInFuture { .. } => true,
            // A guard: uncles skip the wall-clock check today (a miner's skewed clock must not
            // fork us off), so this cannot be produced.
            ConsensusError::Other(err) => match err.downcast_ref::<EtcConsensusError>() {
                Some(EtcConsensusError::UncleHeader { source, .. }) => {
                    matches!(source.as_ref(), ConsensusError::TimestampIsInFuture { .. })
                }
                Some(EtcConsensusError::UncleAncestorsUnavailable { .. }) => true,
                _ => false,
            },
            _ => false,
        }
    }
}

impl<C> FullConsensus<EthPrimitives> for EtcConsensus<C>
where
    C: EthChainSpec<Header = Header> + EtcHardforks + Debug + Send + Sync,
{
    fn validate_block_post_execution(
        &self,
        block: &RecoveredBlock<Block>,
        result: &BlockExecutionResult<Receipt>,
        receipt_root_bloom: Option<ReceiptRootBloom>,
        block_access_list_hash: Option<B256>,
    ) -> Result<(), ConsensusError> {
        self.warn_pre_atlantis_receipts(block.header().number(), false);
        // Final, so before the only check that can fail transiently; neither needs execution.
        self.validate_content(block.header(), block.body())?;
        self.validate_uncle_ancestry(block)?;
        validate_block_post_execution(
            block,
            &*self.chain_spec,
            result,
            receipt_root_bloom,
            block_access_list_hash,
        )?;
        // Reth checks the logs bloom only from Byzantium; it needs no state, so check it
        // for every block. The receipts root stays unchecked before Atlantis: those receipts
        // commit to a post-state root that Reth's `Receipt` does not hold.
        if !self.chain_spec.is_byzantium_active_at_block(block.header().number()) {
            let bloom = match receipt_root_bloom {
                Some((_, bloom)) => bloom,
                None => result.receipts.iter().fold(Bloom::ZERO, |acc, r| acc | r.bloom()),
            };
            let expected = Bloom::from(*block.header().logs_bloom());
            if bloom != expected {
                return Err(ConsensusError::BodyBloomLogDiff(
                    GotExpected { got: bloom, expected }.into(),
                ));
            }
        }
        // For the uncle check of its children: only a block that passed every rule here (the
        // state root comes later). Its parent passed first: a block executes after its parent.
        let entry = (block.clone_sealed_header(), block.body().ommers.clone());
        self.recent.lock().insert(block.hash(), entry);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::is_transient_validation_error;
    use alloy_consensus::{
        proofs::{calculate_ommers_root, calculate_transaction_root},
        SignableTransaction, TxLegacy, EMPTY_ROOT_HASH,
    };
    use alloy_primitives::{address, b256, hex, Bytes, Signature, B64};
    use etc_chainspec::{EtcChainSpec, CLASSIC};
    use reth_ethereum_primitives::TransactionSigned;
    use std::{assert_matches, collections::HashMap};

    /// Classic's rules with the required blocks of its chain spec. `EtcConsensus::new` reads
    /// `RETC_NO_CHECKPOINT`, so it is built under the lock of the tests that set the variable
    /// (`crate::required::tests::TEST_ENV`): none of them shows a disabled checkpoint to another.
    fn consensus() -> EtcConsensus<EtcChainSpec> {
        let _env = crate::required::tests::TEST_ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        EtcConsensus::new(CLASSIC.clone())
            .with_seal_policy(SealCheckPolicy::Sampled { interval: u64::MAX, full_from: u64::MAX })
    }

    /// Unwraps the ETC error carried inside [`ConsensusError::Other`].
    fn etc_error(err: &ConsensusError) -> &EtcConsensusError {
        err.downcast_other_ref().unwrap_or_else(|| panic!("not an ETC error: {err}"))
    }

    fn block_1() -> SealedHeader {
        SealedHeader::seal_slow(Header {
            parent_hash: b256!(
                "0xd4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3"
            ),
            ommers_hash: b256!(
                "0x1dcc4de8dec75d7aab85b567b6ccd41ad312451b948a7413f0a142fd40d49347"
            ),
            beneficiary: address!("0x05a56e2d52c817161883f50c441c3228cfe54d9f"),
            state_root: b256!("0xd67e4d450343046425ae4271474353857ab860dbc0a1dde64b41b5cd3a532bf3"),
            transactions_root: b256!(
                "0x56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421"
            ),
            receipts_root: b256!(
                "0x56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421"
            ),
            difficulty: U256::from(0x3ff800000u64),
            number: 1,
            gas_limit: 5000,
            gas_used: 0,
            timestamp: 1_438_269_988,
            extra_data: Bytes::from_static(&hex!(
                "476574682f76312e302e302f6c696e75782f676f312e342e32"
            )),
            mix_hash: b256!("0x969b900de27b6ac6a67742365dd65f55a0526c41fd18e1b16f1a1215c2e66f59"),
            nonce: B64::from(hex!("539bd4979fef1ec4")),
            ..Default::default()
        })
    }

    /// An empty block at height 10 with the given uncles, consistent with Reth's pre-execution
    /// checks (ommers root, transaction root, no withdrawals).
    fn block_with_uncles(uncles: Vec<Header>) -> SealedBlock<Block> {
        let header = Header {
            number: 10,
            difficulty: U256::from(1),
            gas_limit: 5000,
            ommers_hash: calculate_ommers_root(&uncles),
            transactions_root: EMPTY_ROOT_HASH,
            ..Default::default()
        };
        SealedBlock::seal_slow(Block {
            header,
            body: BlockBody { transactions: Vec::new(), ommers: uncles, withdrawals: None },
        })
    }

    /// A child of `parent` mined `dt` seconds later with the difficulty the rules require. `salt`
    /// goes into the extra data so siblings have different hashes.
    fn child(
        consensus: &EtcConsensus<EtcChainSpec>,
        parent: &SealedHeader,
        dt: u64,
        salt: u8,
        uncles: &[Header],
    ) -> SealedHeader {
        let timestamp = parent.timestamp + dt;
        SealedHeader::seal_slow(Header {
            parent_hash: parent.hash(),
            number: parent.number + 1,
            timestamp,
            gas_limit: 5000,
            difficulty: consensus.next_difficulty(parent.header(), timestamp),
            ommers_hash: calculate_ommers_root(uncles),
            transactions_root: EMPTY_ROOT_HASH,
            receipts_root: EMPTY_ROOT_HASH,
            extra_data: Bytes::from(vec![salt]),
            ..Default::default()
        })
    }

    /// A chain of `len` blocks numbered from 1, oldest first, with valid difficulties.
    fn chain_of(consensus: &EtcConsensus<EtcChainSpec>, len: usize) -> Vec<SealedHeader> {
        let mut chain = vec![SealedHeader::seal_slow(Header {
            number: 1,
            timestamp: 1_438_269_988,
            gas_limit: 5000,
            difficulty: U256::from(0x3ff800000u64),
            transactions_root: EMPTY_ROOT_HASH,
            receipts_root: EMPTY_ROOT_HASH,
            ommers_hash: calculate_ommers_root::<Header>(&[]),
            ..Default::default()
        })];
        while chain.len() < len {
            let next = child(consensus, chain.last().unwrap(), 13, 0, &[]);
            chain.push(next);
        }
        chain
    }

    /// A lookup that knows `blocks` (header and ommers), nothing else.
    fn lookup_of(blocks: &[(SealedHeader, Vec<Header>)]) -> AncestorLookup {
        let known: HashMap<B256, AncestorBlock> =
            blocks.iter().map(|(h, o)| (h.hash(), (h.clone(), o.clone()))).collect();
        AncestorLookup::new(move |hash| known.get(&hash).cloned())
    }

    /// The canonical chain without uncles as lookup input.
    fn canonical(chain: &[SealedHeader]) -> Vec<(SealedHeader, Vec<Header>)> {
        chain.iter().map(|h| (h.clone(), Vec::new())).collect()
    }

    /// A block on `parent` carrying `uncles`, consistent with Reth's pre-execution checks.
    fn block_on(
        consensus: &EtcConsensus<EtcChainSpec>,
        parent: &SealedHeader,
        uncles: Vec<Header>,
    ) -> SealedBlock<Block> {
        let header = child(consensus, parent, 13, 9, &uncles).into_header();
        SealedBlock::seal_slow(Block {
            header,
            body: BlockBody { transactions: Vec::new(), ommers: uncles, withdrawals: None },
        })
    }

    /// Runs post-execution validation with an empty execution result.
    fn post_validate(
        consensus: &EtcConsensus<EtcChainSpec>,
        block: &SealedBlock<Block>,
    ) -> Result<(), ConsensusError> {
        let recovered = RecoveredBlock::new_sealed(block.clone(), Vec::new());
        let result = BlockExecutionResult::default();
        consensus.validate_block_post_execution(&recovered, &result, None, None)
    }

    /// Asserts that `block` breaks a block rule, which no other delivery fixes: pre-execution
    /// accepts it, post-execution rejects it for good and it stays out of the ancestor cache.
    fn breaks_a_block_rule(
        consensus: &EtcConsensus<EtcChainSpec>,
        block: &SealedBlock<Block>,
    ) -> ConsensusError {
        consensus.validate_block_pre_execution(block).expect("the body is the header's");
        let root = Some(block.header().transactions_root);
        consensus.validate_block_pre_execution_with_tx_root(block, root).expect("with a root");
        let err = post_validate(consensus, block).unwrap_err();
        assert!(!Consensus::<Block>::is_transient_error(consensus, &err), "{err}");
        assert!(consensus.recent.lock().get(&block.hash()).is_none(), "{err}");
        err
    }

    #[test]
    fn seal_policy() {
        assert!(SealCheckPolicy::Full.should_check(7));
        let sampled = SealCheckPolicy::Sampled { interval: 100, full_from: 1_000 };
        assert!(sampled.should_check(0));
        assert!(sampled.should_check(500));
        assert!(!sampled.should_check(501));
        assert!(sampled.should_check(1_001));
        // The test-only `Off` checks none, where the widest sampling still checks block 0.
        let widest = SealCheckPolicy::Sampled { interval: u64::MAX, full_from: u64::MAX };
        assert!(widest.should_check(0));
        assert!(!SealCheckPolicy::Off.should_check(0));
        assert!(!SealCheckPolicy::Off.should_check(u64::MAX));
    }

    #[test]
    fn an_uncle_numbered_0_without_work_passes_only_with_the_seal_check_off() {
        let mut uncle = block_1().clone_header();
        uncle.number = 0;
        uncle.nonce = B64::from(7u64);
        let header = Header { number: 2, ..block_1().clone_header() };
        let body = BlockBody { ommers: vec![uncle], ..Default::default() };
        let sampled = consensus();
        let err = sampled.validate_content(&header, &body).unwrap_err();
        assert_matches!(etc_error(&err), EtcConsensusError::UncleHeader { source, .. }
            if matches!(etc_error(source), EtcConsensusError::Seal(_)));
        sampled.with_seal_policy(SealCheckPolicy::Off).validate_content(&header, &body).unwrap();
    }

    #[test]
    fn block_1_follows_genesis() {
        let consensus = consensus();
        let genesis = CLASSIC.inner.sealed_genesis_header();
        let block_1 = block_1();
        consensus.validate_header(&block_1).unwrap();
        consensus.validate_header_against_parent(&block_1, &genesis).unwrap();
    }

    #[test]
    fn rejects_wrong_difficulty_and_post_merge_fields() {
        let consensus = consensus();
        let genesis = CLASSIC.inner.sealed_genesis_header();
        let mut header = block_1().into_header();
        let difficulty = header.difficulty;
        header.difficulty += U256::from(1);
        let sealed = SealedHeader::seal_slow(header.clone());
        let err = consensus.validate_header_against_parent(&sealed, &genesis).unwrap_err();
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::DifficultyMismatch { got, expected }
                if *got == difficulty + U256::from(1) && *expected == difficulty
        );

        header.difficulty = difficulty;
        header.base_fee_per_gas = Some(7);
        let err = consensus.validate_header(&SealedHeader::seal_slow(header.clone())).unwrap_err();
        assert_matches!(etc_error(&err), EtcConsensusError::BaseFeeUnexpected);

        header.base_fee_per_gas = None;
        header.withdrawals_root = Some(B256::ZERO);
        assert_matches!(
            consensus.validate_header(&SealedHeader::seal_slow(header.clone())),
            Err(ConsensusError::WithdrawalsRootUnexpected)
        );

        header.withdrawals_root = None;
        header.difficulty = U256::ZERO;
        let err = consensus.validate_header(&SealedHeader::seal_slow(header)).unwrap_err();
        assert_matches!(etc_error(&err), EtcConsensusError::ZeroDifficulty);
    }

    #[test]
    fn the_seal_free_rules_are_the_ones_validate_header_applies() {
        let sealed = block_1();
        validate_header_without_seal(sealed.header(), &*CLASSIC).unwrap();

        let mut header = sealed.clone_header();
        header.extra_data = Bytes::from(vec![0; MAXIMUM_EXTRA_DATA_SIZE + 1]);
        let err = validate_header_without_seal(&header, &*CLASSIC).unwrap_err();
        assert_matches!(err, ConsensusError::ExtraDataExceedsMax { len: 33 });
        // The same verdict from `validate_header`, which adds the seal and the required blocks.
        let sealed = SealedHeader::seal_slow(header.clone());
        let full = consensus().validate_header(&sealed).unwrap_err();
        assert_matches!(full, ConsensusError::ExtraDataExceedsMax { len: 33 });

        header.extra_data = Bytes::new();
        header.gas_used = header.gas_limit + 1;
        assert_matches!(
            validate_header_without_seal(&header, &*CLASSIC),
            Err(ConsensusError::HeaderGasUsedExceedsGasLimit { .. })
        );
    }

    #[test]
    fn enforces_required_block_hashes() {
        let consensus = consensus();
        let header = Header {
            number: 1_920_000,
            difficulty: U256::from(1),
            timestamp: 1_469_020_840,
            gas_limit: 5000,
            ..Default::default()
        };
        let sealed = SealedHeader::seal_slow(header);
        let err = consensus.validate_header(&sealed).unwrap_err();
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::RequiredBlockHashMismatch { number: 1_920_000, expected, got }
                if *expected == CLASSIC.required_block_hash(1_920_000).unwrap()
                    && *got == sealed.hash()
        );
    }

    #[test]
    fn future_timestamps_are_transient() {
        let consensus = consensus();
        let header = Header {
            number: 1,
            difficulty: U256::from(1),
            timestamp: u64::MAX / 2,
            gas_limit: 5000,
            ..Default::default()
        };
        let err = consensus.validate_header(&SealedHeader::seal_slow(header)).unwrap_err();
        assert_matches!(err, ConsensusError::TimestampIsInFuture { .. });
        assert!(Consensus::<Block>::is_transient_error(&consensus, &err));
    }

    #[test]
    fn validate_header_ignoring_clock_checks_the_seal_not_the_clock() {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        let sealed = SealedHeader::seal_slow(Header {
            number: 1,
            difficulty: U256::from(1),
            timestamp: now + 20,
            gas_limit: 5000,
            ..Default::default()
        });
        let consensus = consensus();
        assert_matches!(
            consensus.validate_header(&sealed),
            Err(ConsensusError::TimestampIsInFuture { .. })
        );
        consensus.validate_header_ignoring_clock(&sealed).unwrap();
        // A full seal check refuses the same header for its seal, not its clock.
        let strict = consensus.with_seal_policy(SealCheckPolicy::Full);
        let err = strict.validate_header_ignoring_clock(&sealed).unwrap_err();
        assert!(!matches!(err, ConsensusError::TimestampIsInFuture { .. }), "{err}");
    }

    #[test]
    fn the_nodes_own_block_skips_the_clock_in_every_clone() {
        let consensus = consensus();
        let header = |salt: u64| {
            SealedHeader::seal_slow(Header {
                number: 1,
                difficulty: U256::from(1),
                timestamp: u64::MAX / 2,
                gas_limit: 5000,
                nonce: B64::from(salt),
                ..Default::default()
            })
        };
        let future = |header| {
            matches!(
                consensus.validate_header(header),
                Err(ConsensusError::TimestampIsInFuture { .. })
            )
        };
        let (own, other) = (header(1), header(2));
        consensus.exempt_own_block(own.hash());
        consensus.validate_header(&own).unwrap();
        consensus.without_required_blocks().validate_header(&own).unwrap();
        assert!(future(&other));
        // Only the last few are kept.
        for salt in 3..3 + OWN_BLOCKS as u64 {
            consensus.exempt_own_block(header(salt).hash());
        }
        assert!(future(&own));
    }

    #[test]
    fn a_future_timestamped_uncle_is_accepted_and_stays_transient() {
        let consensus = consensus();
        // An uncle well in the future: the wall-clock check is skipped for uncles, so the
        // including block is accepted.
        let uncle = Header {
            number: 9,
            difficulty: U256::from(1),
            gas_limit: 5000,
            timestamp: u64::MAX / 2,
            ..Default::default()
        };
        post_validate(&consensus, &block_with_uncles(vec![uncle])).unwrap();

        // The same header as a block is still rejected, and the wrapped uncle error stays
        // transient, so it is never cached as permanently invalid.
        let wrapped = ConsensusError::from(EtcConsensusError::UncleHeader {
            hash: B256::ZERO,
            source: Box::new(ConsensusError::TimestampIsInFuture {
                timestamp: u64::MAX / 2,
                present_timestamp: 0,
            }),
        });
        assert!(Consensus::<Block>::is_transient_error(&consensus, &wrapped));
    }

    #[test]
    fn uncle_headers_get_the_header_rules() {
        let consensus = consensus();
        let uncle =
            Header { number: 9, difficulty: U256::from(1), gas_limit: 5000, ..Default::default() };
        post_validate(&consensus, &block_with_uncles(vec![uncle.clone()])).unwrap();

        // An uncle with a post-merge field is rejected with the uncle's hash and the rule.
        let bad = Header { base_fee_per_gas: Some(7), ..uncle.clone() };
        let block = block_with_uncles(vec![uncle.clone(), bad.clone()]);
        let err = breaks_a_block_rule(&consensus, &block);
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::UncleHeader { hash, source }
                if *hash == bad.hash_slow()
                    && matches!(etc_error(source), EtcConsensusError::BaseFeeUnexpected)
        );

        // The context-free uncle rules run first.
        let block = block_with_uncles(vec![uncle.clone(), uncle.clone()]);
        let err = breaks_a_block_rule(&consensus, &block);
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::Uncle(UncleError::Duplicate { hash }) if *hash == uncle.hash_slow()
        );
    }

    #[test]
    fn the_context_free_uncle_rules_are_block_rules() {
        let consensus = consensus();
        let uncle = |number, salt: u8| Header {
            number,
            difficulty: U256::from(1),
            gas_limit: 5000,
            extra_data: Bytes::from(vec![salt]),
            ..Default::default()
        };
        let three = vec![uncle(9, 1), uncle(8, 2), uncle(7, 3)];
        let err = breaks_a_block_rule(&consensus, &block_with_uncles(three));
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::Uncle(UncleError::TooMany { count: 3 })
        );
        // Seven behind the block, and its own number: the depth bounds where a seal is checked.
        for number in [3, 10] {
            let err = breaks_a_block_rule(&consensus, &block_with_uncles(vec![uncle(number, 1)]));
            assert_matches!(
                etc_error(&err),
                EtcConsensusError::Uncle(UncleError::InvalidDepth {
                    uncle_number,
                    block_number: 10,
                }) if *uncle_number == number
            );
        }
        post_validate(&consensus, &block_with_uncles(vec![uncle(4, 1)])).unwrap();
    }

    #[test]
    fn pre_execution_checks_that_the_body_is_the_headers() {
        let consensus = consensus();
        let uncle =
            Header { number: 9, difficulty: U256::from(1), gas_limit: 5000, ..Default::default() };
        let mut block = block_with_uncles(vec![uncle]).into_block();
        block.body.ommers.clear();
        assert_matches!(
            consensus.validate_block_pre_execution(&SealedBlock::seal_slow(block)),
            Err(ConsensusError::BodyOmmersHashDiff(_))
        );

        let mut block = block_with_s(1_150_000, U256::from(1)).into_block();
        block.header.transactions_root = EMPTY_ROOT_HASH;
        assert_matches!(
            consensus.validate_block_pre_execution(&SealedBlock::seal_slow(block)),
            Err(ConsensusError::BodyTransactionRootDiff(_))
        );
    }

    /// An empty-uncles block at `number` carrying `tx`.
    fn block_with_tx(number: u64, tx: TransactionSigned) -> SealedBlock<Block> {
        let header = Header {
            number,
            difficulty: U256::from(1),
            gas_limit: 5000,
            ommers_hash: calculate_ommers_root(&[] as &[Header]),
            transactions_root: calculate_transaction_root(std::slice::from_ref(&tx)),
            receipts_root: EMPTY_ROOT_HASH,
            ..Default::default()
        };
        SealedBlock::seal_slow(Block {
            header,
            body: BlockBody { transactions: vec![tx], ommers: Vec::new(), withdrawals: None },
        })
    }

    /// An empty-uncles block at `number` with one legacy transaction, with chain id `chain_id`.
    fn block_with_legacy_tx(number: u64, chain_id: Option<u64>) -> SealedBlock<Block> {
        let tx = TransactionSigned::Legacy(
            TxLegacy { chain_id, gas_limit: 21_000, ..Default::default() }
                .into_signed(Signature::test_signature()),
        );
        block_with_tx(number, tx)
    }

    /// A block at `number` with one legacy transaction signed with `s`; the signature need not
    /// recover to anyone.
    fn block_with_s(number: u64, s: U256) -> SealedBlock<Block> {
        let signature = Signature::new(U256::from(1), s, false);
        let tx = TransactionSigned::Legacy(
            TxLegacy { gas_limit: 21_000, ..Default::default() }.into_signed(signature),
        );
        block_with_tx(number, tx)
    }

    #[test]
    fn high_s_signatures_are_invalid_from_homestead() {
        let consensus = consensus();
        let half = SECP256K1N_HALF;
        // Frontier accepts any s below the curve order; Homestead (1,150,000) only s <= n/2.
        for s in [half, half + U256::from(1)] {
            let block = block_with_s(1_149_999, s);
            post_validate(&consensus, &block).expect("Frontier accepts any s");
        }
        post_validate(&consensus, &block_with_s(1_150_000, half)).unwrap();
        post_validate(&consensus, &block_with_s(1_150_000, U256::from(1))).unwrap();
        for number in [1_150_000, 3_000_000, 19_250_000] {
            let block = block_with_s(number, half + U256::from(1));
            let err = breaks_a_block_rule(&consensus, &block);
            assert_matches!(etc_error(&err), EtcConsensusError::HighSSignature { hash }
                if *hash == *block.body().transactions[0].tx_hash());
        }
    }

    #[test]
    fn high_s_is_rejected_on_every_transaction_type() {
        use alloy_consensus::TxEip2930;
        let consensus = consensus();
        let signature = Signature::new(U256::from(1), SECP256K1N_HALF + U256::from(1), false);
        let tx = TransactionSigned::Eip2930(
            TxEip2930 { chain_id: 61, gas_limit: 21_000, ..Default::default() }
                .into_signed(signature),
        );
        let block = block_with_tx(9_573_000, tx);
        let err = breaks_a_block_rule(&consensus, &block);
        assert_matches!(etc_error(&err), EtcConsensusError::HighSSignature { .. });
    }

    #[test]
    fn protected_transactions_are_invalid_before_die_hard() {
        // At block 2,999,999 an EIP-155 transaction is rejected with "invalid transaction v, r,
        // s values": the Homestead signer.
        let consensus = consensus();
        let block = block_with_legacy_tx(2_999_999, Some(61));
        let err = breaks_a_block_rule(&consensus, &block);
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::ProtectedTransactionBeforeDieHard { chain_id: 61, .. }
        );
        post_validate(&consensus, &block_with_legacy_tx(2_999_999, None)).unwrap();
        post_validate(&consensus, &block_with_legacy_tx(3_000_000, Some(61))).unwrap();
        post_validate(&consensus, &block_with_legacy_tx(3_000_000, None)).unwrap();
    }

    /// The uncle of a block on top of `chain`: a sibling of `chain[at]`'s child.
    fn sibling_of_next(
        consensus: &EtcConsensus<EtcChainSpec>,
        chain: &[SealedHeader],
        at: usize,
    ) -> Header {
        child(consensus, &chain[at], 14, 7, &[]).into_header()
    }

    #[test]
    fn a_valid_uncle_is_accepted_with_the_ancestors_from_the_lookup() {
        let consensus = consensus();
        let chain = chain_of(&consensus, 10);
        consensus.set_ancestor_lookup(lookup_of(&canonical(&chain)));
        // Block 11 on block 10, with a sibling of block 9 (child of block 8) as uncle.
        let uncle = sibling_of_next(&consensus, &chain, 7);
        assert_eq!(uncle.number, 9);
        let block = block_on(&consensus, &chain[9], vec![uncle]);
        post_validate(&consensus, &block).unwrap();
    }

    #[test]
    fn uncles_that_break_the_ancestry_rules_are_rejected_permanently() {
        let consensus = consensus();
        let chain = chain_of(&consensus, 10);
        consensus.set_ancestor_lookup(lookup_of(&canonical(&chain)));
        let good = sibling_of_next(&consensus, &chain, 7);

        let permanent = |block: &SealedBlock<Block>| {
            let err = post_validate(&consensus, block).unwrap_err();
            assert!(!Consensus::<Block>::is_transient_error(&consensus, &err));
            err
        };

        // Unknown parent.
        let orphan = Header { parent_hash: B256::repeat_byte(0xee), ..good.clone() };
        let err = permanent(&block_on(&consensus, &chain[9], vec![orphan.clone()]));
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::Uncle(UncleError::Dangling { hash, .. })
                if *hash == orphan.hash_slow()
        );

        // Wrong difficulty.
        let forged = Header { difficulty: good.difficulty + U256::from(1), ..good.clone() };
        let err = permanent(&block_on(&consensus, &chain[9], vec![forged.clone()]));
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::UncleHeader { hash, source }
                if *hash == forged.hash_slow()
                    && matches!(etc_error(source), EtcConsensusError::DifficultyMismatch { .. })
        );

        // Already included by an ancestor (block 10 carries it).
        let mut blocks = canonical(&chain);
        blocks[9].1 = vec![good.clone()];
        let fresh = self::consensus();
        fresh.set_ancestor_lookup(lookup_of(&blocks));
        let block = block_on(&fresh, &chain[9], vec![good.clone()]);
        let err = post_validate(&fresh, &block).unwrap_err();
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::Uncle(UncleError::Duplicate { hash }) if *hash == good.hash_slow()
        );

        // An ancestor is not an uncle.
        let ancestor = chain[7].header().clone();
        let err = permanent(&block_on(&consensus, &chain[9], vec![ancestor]));
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::Uncle(UncleError::IsAncestor { hash }) if *hash == chain[7].hash()
        );
    }

    #[test]
    fn side_branch_ancestors_come_from_the_cache_of_validated_blocks() {
        let consensus = consensus();
        let chain = chain_of(&consensus, 10);
        // The lookup knows the canonical chain only.
        consensus.set_ancestor_lookup(lookup_of(&canonical(&chain)));

        // S1 (block 9) is a side block on block 8, S2 (block 10) is a child of S1.
        let s1 = block_on(&consensus, &chain[7], Vec::new());
        let s2_parent = s1.sealed_header().clone();
        let uncle = child(&consensus, &chain[5], 14, 7, &[]).into_header();
        assert_eq!(uncle.number, 7);
        let s2 = block_on(&consensus, &s2_parent, vec![uncle]);
        let fake = Header { difficulty: U256::from(1), ..s2.body().ommers[0].clone() };
        let s2_fake = block_on(&consensus, &s2_parent, vec![fake]);

        // S1 is unknown to the lookup and not yet validated: pre-execution is not enough.
        consensus.validate_block_pre_execution(&s1).unwrap();
        let err = post_validate(&consensus, &s2).unwrap_err();
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::UncleAncestorsUnavailable { missing, .. }
                if *missing == s2_parent.hash()
        );

        post_validate(&consensus, &s1).unwrap();
        post_validate(&consensus, &s2).unwrap();

        let err = post_validate(&consensus, &s2_fake).unwrap_err();
        assert!(!Consensus::<Block>::is_transient_error(&consensus, &err));
        assert_matches!(etc_error(&err), EtcConsensusError::UncleHeader { .. });
    }

    #[test]
    fn a_missing_ancestor_is_transient() {
        let consensus = consensus();
        let chain = chain_of(&consensus, 10);
        let uncle = sibling_of_next(&consensus, &chain, 7);
        // Block 9 is unknown to both sources.
        let mut known = canonical(&chain);
        let missing = known.remove(8).0.hash();
        consensus.set_ancestor_lookup(lookup_of(&known));

        let block = block_on(&consensus, &chain[9], vec![uncle]);
        let err = post_validate(&consensus, &block).unwrap_err();
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::UncleAncestorsUnavailable { block: b, missing: m }
                if *b == block.hash() && *m == missing
        );
        assert!(Consensus::<Block>::is_transient_error(&consensus, &err));
    }

    #[test]
    fn a_broken_block_rule_is_reported_before_a_missing_ancestor() {
        let consensus = consensus();
        let chain = chain_of(&consensus, 10);
        let uncle = sibling_of_next(&consensus, &chain, 7);
        let bad = Header { base_fee_per_gas: Some(7), ..uncle };
        let mut known = canonical(&chain);
        known.remove(8);
        consensus.set_ancestor_lookup(lookup_of(&known));

        // Final, so the block is not held back waiting for an ancestor that changes nothing.
        let block = block_on(&consensus, &chain[9], vec![bad]);
        let err = breaks_a_block_rule(&consensus, &block);
        assert_matches!(etc_error(&err), EtcConsensusError::UncleHeader { .. });
    }

    #[test]
    fn without_content_rules_only_the_ancestry_rules_hold_the_uncles() {
        let consensus = consensus();
        let chain = chain_of(&consensus, 10);
        let uncle = sibling_of_next(&consensus, &chain, 7);
        let long = Header { extra_data: vec![0; 33].into(), ..uncle };
        consensus.set_ancestor_lookup(lookup_of(&canonical(&chain)));
        let block = block_on(&consensus, &chain[9], vec![long.clone()]);
        let err = breaks_a_block_rule(&consensus, &block);
        assert_matches!(etc_error(&err), EtcConsensusError::UncleHeader { .. });

        let lax = consensus.without_content_rules();
        post_validate(&lax, &block).unwrap();
        let too_many = block_on(&lax, &chain[9], vec![long; 3]);
        assert!(post_validate(&lax, &too_many).is_err(), "the ancestry rules still apply");
    }

    #[test]
    fn a_short_chain_is_a_complete_walk() {
        let consensus = consensus();
        // Block 1 is the lowest block this test chain has; its parent is not found, so a walk
        // that reaches it is incomplete, while the real genesis ends the walk.
        let genesis = CLASSIC.inner.sealed_genesis_header();
        consensus.set_ancestor_lookup(lookup_of(&[(genesis.clone(), Vec::new())]));
        let block_1 = block_1();
        let ancestry = consensus.uncle_ancestry(&block_1).unwrap();
        assert_eq!(ancestry.ancestors.len(), 1);
        assert_eq!(ancestry.ancestors[0].hash(), genesis.hash());
    }

    #[test]
    fn without_a_lookup_the_ancestry_rules_are_skipped() {
        let consensus = consensus();
        let chain = chain_of(&consensus, 10);
        let uncle = sibling_of_next(&consensus, &chain, 7);
        let orphan = Header { parent_hash: B256::repeat_byte(0xee), ..uncle };
        let block = block_on(&consensus, &chain[9], vec![orphan]);
        post_validate(&consensus, &block).unwrap();
    }

    #[test]
    fn pre_execution_never_fails_for_lack_of_ancestors() {
        let consensus = consensus();
        let chain = chain_of(&consensus, 10);
        let uncle = sibling_of_next(&consensus, &chain, 7);
        let block = block_on(&consensus, &chain[9], vec![uncle]);

        // No lookup at all, then a lookup that finds nothing.
        consensus.validate_block_pre_execution(&block).unwrap();
        consensus.set_ancestor_lookup(AncestorLookup::new(|_| None));
        consensus.validate_block_pre_execution(&block).unwrap();
    }

    #[test]
    fn only_a_block_that_passed_post_execution_is_remembered() {
        let consensus = consensus();
        let chain = chain_of(&consensus, 3);
        let good = block_on(&consensus, &chain[2], Vec::new());
        consensus.validate_block_pre_execution(&good).unwrap();
        assert!(consensus.recent.lock().get(&good.hash()).is_none(), "pre-execution only");
        post_validate(&consensus, &good).unwrap();
        let (header, ommers) = consensus.recent.lock().get(&good.hash()).unwrap();
        assert_eq!(header.hash(), good.hash());
        assert!(ommers.is_empty());

        // Execution disagrees with the header: post-execution fails after the block rules passed.
        let mut bad = block_on(&consensus, &chain[2], Vec::new()).into_block();
        bad.header.gas_used = 1;
        let bad = SealedBlock::seal_slow(bad);
        assert_matches!(post_validate(&consensus, &bad), Err(ConsensusError::BlockGasUsed { .. }));
        assert!(consensus.recent.lock().get(&bad.hash()).is_none());
        // The last check, the logs bloom before Byzantium, also runs before the block is cached.
        let mut bad = block_on(&consensus, &chain[2], Vec::new()).into_block();
        bad.header.logs_bloom = Bloom::repeat_byte(1);
        let bad = SealedBlock::seal_slow(bad);
        assert_matches!(post_validate(&consensus, &bad), Err(ConsensusError::BodyBloomLogDiff(_)));
        assert!(consensus.recent.lock().get(&bad.hash()).is_none());

        // Thousands of ommers whose root the header commits to: stored by nobody.
        let ommers: Vec<Header> = (0..4096u16)
            .map(|i| Header {
                number: 2,
                extra_data: Bytes::from(i.to_be_bytes().to_vec()),
                ..Default::default()
            })
            .collect();
        let many = block_on(&consensus, &chain[2], ommers);
        let err = breaks_a_block_rule(&consensus, &many);
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::Uncle(UncleError::TooMany { count: 4096 })
        );
    }

    // ---- header ranges --------------------------------------------------------------------------

    fn seals_checked() -> usize {
        SEALS_CHECKED.with(std::cell::Cell::get)
    }

    #[test]
    fn a_range_with_a_broken_link_is_refused_before_any_seal() {
        let consensus = consensus().with_seal_policy(SealCheckPolicy::Full);
        let mut chain = chain_of(&consensus, 3);
        // A forged lowest header: its seal is wrong (and would build the epoch 0 cache), and the
        // next header does not link to it.
        let mut forged = chain[0].clone_header();
        forged.nonce = B64::from(7u64);
        chain[0] = SealedHeader::seal_slow(forged);
        let link = consensus.validate_header_against_parent(&chain[1], &chain[0]).unwrap_err();

        let before = seals_checked();
        let err = consensus.validate_header_range(&chain).unwrap_err();
        assert_eq!(seals_checked(), before, "no seal is verified");
        assert!(err.to_string().contains(&link.to_string()), "{err}");
    }

    #[test]
    fn a_seal_free_failure_anywhere_in_a_range_comes_before_any_seal() {
        let consensus = consensus().with_seal_policy(SealCheckPolicy::Full);
        let mut chain = chain_of(&consensus, 3);
        let mut top = chain[2].clone_header();
        top.base_fee_per_gas = Some(1);
        chain[2] = SealedHeader::seal_slow(top);

        let before = seals_checked();
        let err = consensus.validate_header_range(&chain).unwrap_err();
        assert_eq!(seals_checked(), before, "no seal is verified");
        assert!(err.to_string().contains("base fee"), "{err}");
    }

    #[test]
    fn a_range_with_good_links_and_a_bad_seal_is_refused_at_the_seal() {
        let consensus = consensus().with_seal_policy(SealCheckPolicy::Full);
        let chain = chain_of(&consensus, 3);
        let seal = consensus.validate_header(&chain[0]).unwrap_err();
        assert_matches!(etc_error(&seal), EtcConsensusError::Seal(_));

        let before = seals_checked();
        let err = consensus.validate_header_range(&chain).unwrap_err();
        assert_eq!(seals_checked(), before + 1, "the first bad seal ends the range");
        assert!(err.to_string().contains(&seal.to_string()), "{err}");
    }

    #[test]
    fn a_valid_range_passes() {
        // No seal is sampled here: the links, the difficulties and the seal-free rules.
        let consensus = consensus();
        let chain = chain_of(&consensus, 5);
        consensus.validate_header_range(&chain).unwrap();
        consensus.validate_header_range(&chain[..1]).unwrap();
        consensus.validate_header_range(&[]).unwrap();

        // With every seal checked, a range of the one real header.
        let strict = consensus.with_seal_policy(SealCheckPolicy::Full);
        let before = seals_checked();
        strict.validate_header_range(&[block_1()]).unwrap();
        assert_eq!(seals_checked(), before + 1);
    }

    #[test]
    fn a_range_is_held_to_the_required_blocks() {
        let chain = chain_of(&consensus(), 3);
        let required = crate::test_utils::Source::Operator.require(&[(2, B256::repeat_byte(0xaa))]);
        let pinned = EtcConsensus::with_required(CLASSIC.clone(), required)
            .with_seal_policy(SealCheckPolicy::Sampled { interval: u64::MAX, full_from: u64::MAX });
        let err = pinned.validate_header_range(&chain).unwrap_err();
        assert!(err.to_string().contains("must have hash"), "{err}");
    }

    // ---- seals of submitted work ----------------------------------------------------------------

    #[test]
    fn verify_seal_ignores_a_sampled_policy() {
        // `consensus()` never samples a seal, so the header rules accept a wrong nonce; a
        // submitted solution is checked all the same.
        let consensus = consensus();
        let good = block_1();
        consensus.verify_seal(good.header()).unwrap();
        let mut bad = good.clone_header();
        bad.nonce = B64::from(hex!("539bd4979fef1ec5"));
        consensus.validate_header(&SealedHeader::seal_slow(bad.clone())).unwrap();
        assert_matches!(
            consensus.verify_seal(&bad),
            Err(EtcConsensusError::Seal(SealError::MixHashMismatch { .. }))
        );
    }

    #[test]
    fn verify_seal_refuses_a_wrong_mix() {
        let consensus = consensus();
        let mut header = block_1().into_header();
        let mix = header.mix_hash;
        let wrong = B256::repeat_byte(0x11);
        header.mix_hash = wrong;
        // The mix hash is not part of the seal hash, so the computed mix is the real one.
        assert_matches!(
            consensus.verify_seal(&header),
            Err(EtcConsensusError::Seal(SealError::MixHashMismatch { expected, computed }))
                if expected == wrong && computed == mix
        );
        header.mix_hash = mix;
        consensus.verify_seal(&header).unwrap();
        header.difficulty = U256::ZERO;
        assert_matches!(
            consensus.verify_seal(&header),
            Err(EtcConsensusError::Seal(SealError::ZeroDifficulty))
        );
    }

    #[test]
    fn warm_seal_cache_is_shared_with_clones() {
        let consensus = consensus();
        let header = block_1().into_header();
        consensus.warm_seal_cache(header.number);

        // A clone shares the verifier, so the cache warmed through one is the one it uses.
        let clone = consensus.without_required_blocks();
        let warmed = consensus.etchash.cache(header.number);
        assert!(Arc::ptr_eq(&warmed, &clone.etchash.cache(header.number)));
        assert!(Arc::ptr_eq(&warmed, &clone.etchash.cache(header.number + 1)), "same epoch");
        clone.verify_seal(&header).unwrap();
    }

    // ---- uncle selection ------------------------------------------------------------------------

    /// Classic's rules over a canonical chain of blocks 1 to 10 the lookup knows.
    fn selecting() -> (EtcConsensus<EtcChainSpec>, Vec<SealedHeader>) {
        let consensus = consensus();
        let chain = chain_of(&consensus, 10);
        consensus.set_ancestor_lookup(lookup_of(&canonical(&chain)));
        (consensus, chain)
    }

    /// A sibling of `chain[at]`'s child with a valid header; `salt` tells siblings apart.
    fn sibling(
        consensus: &EtcConsensus<EtcChainSpec>,
        chain: &[SealedHeader],
        at: usize,
        salt: u8,
    ) -> SealedHeader {
        child(consensus, &chain[at], 14, salt, &[])
    }

    #[test]
    fn select_uncles_drops_a_candidate_at_the_new_blocks_number_minus_seven_and_keeps_minus_six() {
        let (consensus, chain) = selecting();
        // On block 10 the new block is 11: a block 5 is six behind it, a block 4 seven.
        let six = sibling(&consensus, &chain, 3, 7);
        let seven = sibling(&consensus, &chain, 2, 7);
        assert_eq!((six.number, seven.number), (5, 4));
        let selected = consensus.select_uncles(&chain[9], [seven.clone(), six.clone()], None);
        assert_eq!(selected, vec![six.clone_header()]);

        // One block earlier the block 4 is six behind and kept: only the depth dropped it.
        let selected = consensus.select_uncles(&chain[8], [seven.clone(), six.clone()], None);
        assert_eq!(selected, vec![seven.clone_header(), six.clone_header()]);
    }

    #[test]
    fn select_uncles_drops_an_ancestor() {
        let (consensus, chain) = selecting();
        let good = sibling(&consensus, &chain, 7, 7);
        let selected = consensus.select_uncles(&chain[9], [chain[7].clone(), good.clone()], None);
        assert_eq!(selected, vec![good.clone_header()]);
    }

    #[test]
    fn select_uncles_drops_a_duplicate() {
        let (consensus, chain) = selecting();
        let good = sibling(&consensus, &chain, 7, 7);
        let selected = consensus.select_uncles(&chain[9], [good.clone(), good.clone()], None);
        assert_eq!(selected, vec![good.clone_header()]);
    }

    #[test]
    fn select_uncles_drops_a_candidate_an_ancestor_already_included() {
        let consensus = consensus();
        let chain = chain_of(&consensus, 10);
        let included = sibling(&consensus, &chain, 7, 7);
        let other = sibling(&consensus, &chain, 6, 8);
        let mut blocks = canonical(&chain);
        blocks[9].1 = vec![included.clone_header()];
        consensus.set_ancestor_lookup(lookup_of(&blocks));
        let selected = consensus.select_uncles(&chain[9], [included, other.clone()], None);
        assert_eq!(selected, vec![other.clone_header()]);
    }

    #[test]
    fn select_uncles_drops_a_candidate_at_a_wrong_depth() {
        let (consensus, chain) = selecting();
        // Siblings of the new block and of its child are not older than it.
        let level = sibling(&consensus, &chain, 9, 7);
        let above = child(&consensus, &level, 14, 7, &[]);
        assert_eq!((level.number, above.number), (11, 12));
        let good = sibling(&consensus, &chain, 7, 7);
        let selected = consensus.select_uncles(&chain[9], [level, above, good.clone()], None);
        assert_eq!(selected, vec![good.clone_header()]);
    }

    #[test]
    fn select_uncles_drops_an_invalid_header() {
        let (consensus, chain) = selecting();
        let good = sibling(&consensus, &chain, 7, 7);
        let reseal = |change: &dyn Fn(&mut Header)| {
            let mut header = good.clone_header();
            change(&mut header);
            SealedHeader::seal_slow(header)
        };
        let invalid = [
            reseal(&|h| h.difficulty += U256::from(1)),
            reseal(&|h| h.difficulty = U256::ZERO),
            reseal(&|h| h.base_fee_per_gas = Some(7)),
            reseal(&|h| h.gas_used = h.gas_limit + 1),
            reseal(&|h| h.parent_hash = B256::repeat_byte(0xee)),
        ];
        let selected = consensus.select_uncles(&chain[9], invalid.clone(), None);
        assert!(selected.is_empty(), "{selected:?}");
        let selected =
            consensus.select_uncles(&chain[9], invalid.into_iter().chain([good.clone()]), None);
        assert_eq!(selected, vec![good.clone_header()]);
    }

    #[test]
    fn select_uncles_keeps_at_most_two() {
        let (consensus, chain) = selecting();
        let candidates: Vec<_> = [7, 6, 5].map(|at| sibling(&consensus, &chain, at, 7)).into();
        let selected = consensus.select_uncles(&chain[9], candidates.clone(), None);
        assert_eq!(selected, vec![candidates[0].clone_header(), candidates[1].clone_header()]);
    }

    #[test]
    fn select_uncles_prefers_the_etherbase() {
        let (consensus, chain) = selecting();
        let etherbase = address!("0x00000000000000000000000000000000000000e7");
        let mut candidates: Vec<_> = [7, 6, 5].map(|at| sibling(&consensus, &chain, at, 7)).into();
        let mut ours = candidates[2].clone_header();
        ours.beneficiary = etherbase;
        candidates[2] = SealedHeader::seal_slow(ours.clone());

        let selected = consensus.select_uncles(&chain[9], candidates.clone(), Some(etherbase));
        assert_eq!(selected, vec![ours, candidates[0].clone_header()]);
        // Another etherbase, or none, keeps the order given.
        let first_two = vec![candidates[0].clone_header(), candidates[1].clone_header()];
        let other = Some(Address::repeat_byte(1));
        assert_eq!(consensus.select_uncles(&chain[9], candidates.clone(), other), first_two);
        assert_eq!(consensus.select_uncles(&chain[9], candidates, None), first_two);
    }

    #[test]
    fn select_uncles_from_a_non_canonical_parent() {
        let plain = consensus();
        let chain = chain_of(&plain, 10);
        // S1 is a side block 9 on block 8; the new block 10 on it can take canonical block 9, a
        // sibling of S1, and not canonical block 10, its own number.
        let s1 = block_on(&plain, &chain[7], Vec::new());
        let parent = s1.sealed_header().clone();
        let candidates = [chain[9].clone(), chain[8].clone()];

        // The canonical chain alone does not know S1: no uncles rather than wrong ones.
        let canonical_only = consensus();
        canonical_only.set_ancestor_lookup(lookup_of(&canonical(&chain)));
        assert!(canonical_only.select_uncles(&parent, candidates.clone(), None).is_empty());

        let mut blocks = canonical(&chain);
        blocks.push((parent.clone(), Vec::new()));
        let consensus = consensus();
        consensus.set_ancestor_lookup(lookup_of(&blocks));
        let selected = consensus.select_uncles(&parent, candidates, None);
        assert_eq!(selected, vec![chain[8].clone_header()]);
        let block = block_on(&consensus, &parent, selected);
        consensus.validate_block_pre_execution(&block).unwrap();
        post_validate(&consensus, &block).unwrap();
    }

    /// A xorshift generator, so the property test is reproducible without a dependency.
    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    #[test]
    fn whatever_select_uncles_returns_passes_validate_uncles() {
        let chain = chain_of(&consensus(), 12);
        let etherbase = Address::repeat_byte(0xe7);
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let (mut some, mut two) = (0, 0);
        for round in 0..64 {
            let consensus = consensus();
            let p = 6 + rng.below(6) as usize;
            let parent = &chain[p];
            let mut blocks = canonical(&chain);

            let mut candidates: Vec<SealedHeader> = Vec::new();
            for _ in 0..rng.below(7) {
                let at = rng.below(p as u64 + 1) as usize;
                let salt = rng.below(250) as u8;
                let fresh = child(&consensus, &chain[at], 10 + rng.below(10), salt, &[]);
                let candidate = match rng.below(7) {
                    0 => SealedHeader::seal_slow(Header {
                        difficulty: fresh.difficulty + U256::from(1),
                        ..fresh.clone_header()
                    }),
                    1 => chain[at].clone(),
                    2 => candidates.last().cloned().unwrap_or(fresh),
                    3 => SealedHeader::seal_slow(Header {
                        parent_hash: B256::repeat_byte(salt),
                        ..fresh.clone_header()
                    }),
                    4 => SealedHeader::seal_slow(Header {
                        beneficiary: etherbase,
                        ..fresh.clone_header()
                    }),
                    5 => {
                        // Rewarded already by a recent ancestor.
                        let by = at.max(p.saturating_sub(3));
                        blocks[by].1.push(fresh.clone_header());
                        fresh
                    }
                    _ => fresh,
                };
                candidates.push(candidate);
            }
            consensus.set_ancestor_lookup(lookup_of(&blocks));
            let ours = (rng.below(2) == 0).then_some(etherbase);

            let selected = consensus.select_uncles(parent, candidates, ours);
            assert!(selected.len() <= MAX_UNCLES, "round {round}");
            let draft = child(&consensus, parent, 13, 9, &selected);
            let ancestry = consensus.uncle_ancestry(&draft).unwrap();
            validate_uncles(&draft, &selected, &ancestry)
                .unwrap_or_else(|err| panic!("round {round}: {err}"));
            // And the block carrying them is accepted whole.
            let block = block_on(&consensus, parent, selected.clone());
            consensus.validate_block_pre_execution(&block).unwrap();
            post_validate(&consensus, &block).unwrap_or_else(|err| panic!("round {round}: {err}"));
            some += usize::from(!selected.is_empty());
            two += usize::from(selected.len() == MAX_UNCLES);
        }
        // The generated sets exercise selection, not only rejection.
        assert!(some > 16 && two > 4, "non-empty {some}, full {two}");
    }

    /// The errors `is_transient_error` reports as transient, with the message the engine answers
    /// `INVALID` with for each (the `Display` of the error, see
    /// [`is_transient_validation_error`]), and the literal text each message has today.
    fn transient_errors() -> Vec<(ConsensusError, String)> {
        let (block, missing) = (B256::repeat_byte(0xaa), B256::repeat_byte(0xbb));
        let future = ConsensusError::TimestampIsInFuture {
            timestamp: 1_700_000_100,
            present_timestamp: 1_700_000_000,
        };
        vec![
            (
                EtcConsensusError::UncleAncestorsUnavailable { block, missing }.into(),
                format!("ancestor {missing} needed for the uncles of block {block} is unavailable"),
            ),
            (
                future.clone(),
                "block timestamp 1700000100 is in the future compared to our clock time 1700000000"
                    .to_string(),
            ),
            (
                EtcConsensusError::UncleHeader { hash: block, source: Box::new(future) }.into(),
                format!(
                    "invalid uncle header {block}: block timestamp 1700000100 is in the future \
                     compared to our clock time 1700000000"
                ),
            ),
        ]
    }

    #[test]
    fn transient_errors_are_recognised_from_the_message_the_engine_answers() {
        let consensus = consensus();
        for (error, message) in transient_errors() {
            // The classification of the consensus and the one of the message agree, and the
            // message is the one pinned here: a change of any `Display` fails this test, which is
            // what keeps the driver from treating a transient answer as final.
            assert!(Consensus::<Block>::is_transient_error(&consensus, &error), "{error}");
            assert_eq!(error.to_string(), message);
            assert!(is_transient_validation_error(&message), "{message}");
        }
    }

    #[test]
    fn permanent_errors_and_look_alike_messages_are_not_transient() {
        let consensus = consensus();
        let (block, missing) = (B256::repeat_byte(0xaa), B256::repeat_byte(0xbb));
        let permanent: Vec<ConsensusError> = vec![
            EtcConsensusError::ZeroDifficulty.into(),
            EtcConsensusError::Uncle(UncleError::Dangling { hash: block, parent: missing }).into(),
            EtcConsensusError::UncleHeader {
                hash: block,
                source: Box::new(EtcConsensusError::ZeroDifficulty.into()),
            }
            .into(),
            ConsensusError::BodyOmmersHashDiff(
                GotExpected { got: block, expected: missing }.into(),
            ),
            ConsensusError::ParentUnknown { hash: missing },
        ];
        for error in permanent {
            assert!(!Consensus::<Block>::is_transient_error(&consensus, &error), "{error}");
            assert!(!is_transient_validation_error(&error.to_string()), "{error}");
        }
        let unavailable =
            format!("ancestor {missing} needed for the uncles of block {block} is unavailable");
        for message in [
            String::new(),
            "bad block".to_string(),
            // Text around the pinned message, or values that do not render the way the error does.
            format!("{unavailable} (again)"),
            format!("prefix: {unavailable}"),
            "ancestor 0xbb needed for the uncles of block 0xaa is unavailable".to_string(),
            format!("ancestor {missing} needed for the uncles of block {block}  is unavailable"),
            "block timestamp +5 is in the future compared to our clock time 1".to_string(),
            "block timestamp 5 is in the future compared to our clock time 1 and more".to_string(),
            format!("invalid uncle header {block}: difficulty is zero"),
        ] {
            assert!(!is_transient_validation_error(&message), "{message}");
        }
    }

    #[test]
    fn the_missing_uncle_ancestor_is_what_post_execution_would_fail_with() {
        let consensus = consensus();
        let chain = chain_of(&consensus, 10);
        let uncle = sibling_of_next(&consensus, &chain, 7);
        let block = block_on(&consensus, &chain[9], vec![uncle]);

        // Without a lookup the ancestry rules are skipped, and so is the question.
        assert_eq!(consensus.missing_uncle_ancestor(&block), None);

        // Block 9 is found by neither source.
        let mut known = canonical(&chain);
        let missing = known.remove(8).0.hash();
        consensus.set_ancestor_lookup(lookup_of(&known));
        assert_eq!(consensus.missing_uncle_ancestor(&block), Some(missing));
        let err = post_validate(&consensus, &block).unwrap_err();
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::UncleAncestorsUnavailable { missing: m, .. } if *m == missing
        );

        // A block without uncles never needs them, and a block validated by this consensus is
        // found in its cache, as a side-branch ancestor is.
        let plain = block_on(&consensus, &chain[9], vec![]);
        assert_eq!(consensus.missing_uncle_ancestor(&plain), None);
        let side = block_on(&consensus, &chain[7], vec![]);
        post_validate(&consensus, &side).unwrap();
        assert!(consensus.recent.lock().get(&side.hash()).is_some());
    }

    // ---- required blocks: one set, three sources ----------------------------------------------
    //
    // A chain spec pin, the release checkpoint and an operator block all end up in one
    // `RequiredBlocks`; each test runs for the three.

    /// Where the required block of a test comes from.
    #[derive(Debug, Clone, Copy)]
    enum Source {
        Pin,
        Checkpoint,
        Operator,
    }

    const SOURCES: [Source; 3] = [Source::Pin, Source::Checkpoint, Source::Operator];

    /// The consensus of Classic's rules that requires `hash` at `number` through `source` (and
    /// nothing else), the set assembled as the node assembles it.
    fn required_by(source: Source, number: u64, hash: B256) -> EtcConsensus<EtcChainSpec> {
        let mut spec = (**CLASSIC).clone();
        spec.params.required_block_hashes = Default::default();
        spec.params.checkpoint = None;
        spec.params.checkpoint_ladder = Vec::new();
        let mut operator = Vec::new();
        match source {
            Source::Pin => {
                spec.params.required_block_hashes.insert(number, hash);
            }
            Source::Checkpoint => spec.params.checkpoint = Some((number, hash)),
            Source::Operator => operator.push(alloy_eips::BlockNumHash::new(number, hash)),
        }
        let (required, _) = RequiredBlocks::from_sources(&spec, false, operator).unwrap();
        EtcConsensus::with_required(Arc::new(spec), required)
            .with_seal_policy(SealCheckPolicy::Sampled { interval: u64::MAX, full_from: u64::MAX })
    }

    #[test]
    fn required_blocks_a_required_block_is_a_permanent_header_rule_for_that_number_only() {
        // `validate_header`, every source: the header at a required number must have the required
        // hash; the error is permanent and is not a parent rule.
        let plain = consensus();
        let chain = chain_of(&plain, 8);
        let sibling = child(&plain, &chain[3], 14, 7, &[]);
        assert_eq!(sibling.number, chain[4].number);
        assert_ne!(sibling.hash(), chain[4].hash());
        for source in SOURCES {
            let consensus = required_by(source, chain[4].number, chain[4].hash());

            consensus.validate_header(&chain[4]).unwrap();
            consensus.validate_header(&chain[5]).unwrap();
            let err = consensus.validate_header(&sibling).unwrap_err();
            assert_matches!(
                etc_error(&err),
                EtcConsensusError::RequiredBlockHashMismatch { number, expected, got }
                    if *number == chain[4].number
                        && *expected == chain[4].hash()
                        && *got == sibling.hash(),
                "{source:?}",
            );
            assert_eq!(
                err.to_string(),
                format!(
                    "block {} must have hash {}, got {}",
                    chain[4].number,
                    chain[4].hash(),
                    sibling.hash()
                ),
                "{source:?}"
            );
            assert!(!Consensus::<Block>::is_transient_error(&consensus, &err), "{source:?}");
            // The parent rules do not see it, and a sibling at another number is free.
            consensus.validate_header_against_parent(&sibling, &chain[3]).unwrap();
            let other = child(&plain, &chain[4], 14, 7, &[]);
            consensus.validate_header(&other).unwrap();
        }
    }

    #[test]
    fn required_blocks_a_required_block_is_checked_before_the_other_header_rules() {
        // The required block is the first rule of `validate_header`: a header at a required number
        // that also breaks another rule reports `RequiredBlockHashMismatch`, so it never pays for
        // a seal check (a millisecond, seconds when an epoch cache must be built).
        let header = |number, difficulty| Header {
            number,
            difficulty: U256::from(difficulty),
            timestamp: 1_469_020_840,
            gas_limit: 5000,
            ..Default::default()
        };
        let mismatch = |err: &ConsensusError| {
            matches!(
                etc_error(err),
                EtcConsensusError::RequiredBlockHashMismatch { number: 1_920_000, .. }
            )
        };
        for source in SOURCES {
            let consensus = required_by(source, 1_920_000, B256::repeat_byte(0x42));
            let both = consensus
                .validate_header(&SealedHeader::seal_slow(header(1_920_000, 0)))
                .unwrap_err();
            assert!(mismatch(&both), "{source:?}: {both}");
            let one = consensus
                .validate_header(&SealedHeader::seal_slow(header(1_920_000, 1)))
                .unwrap_err();
            assert!(mismatch(&one), "{source:?}: {one}");
            // The rule only applies at the required number: next to it the other rules report.
            let err = consensus
                .validate_header(&SealedHeader::seal_slow(header(1_920_001, 0)))
                .unwrap_err();
            assert_matches!(etc_error(&err), EtcConsensusError::ZeroDifficulty, "{source:?}");

            // With every seal checked, the required block is still refused first: the header's
            // seal is not verified (it would fail with another error), and the same header at
            // an unrequired number reports its seal.
            let strict = consensus.with_seal_policy(SealCheckPolicy::Full);
            let err =
                strict.validate_header(&SealedHeader::seal_slow(header(1_920_000, 1))).unwrap_err();
            assert!(mismatch(&err), "{source:?}: {err}");
            let err = strict.validate_header(&SealedHeader::seal_slow(header(5, 1))).unwrap_err();
            assert_matches!(etc_error(&err), EtcConsensusError::Seal(_), "{source:?}: {err}");
        }
    }

    #[test]
    fn required_blocks_a_required_block_is_not_applied_to_uncle_headers() {
        // Uncles, every source: an uncle at a required number with another hash is accepted (it
        // gets the header and parent rules, never the required blocks); the same header as a block
        // of its own is refused.
        let plain = consensus();
        let chain = chain_of(&plain, 10);
        let uncle = sibling_of_next(&plain, &chain, 7);
        assert_eq!(uncle.number, 9);
        assert_ne!(uncle.hash_slow(), chain[8].hash());
        for source in SOURCES {
            let consensus = required_by(source, 9, chain[8].hash());
            consensus.set_ancestor_lookup(lookup_of(&canonical(&chain)));
            let block = block_on(&consensus, &chain[9], vec![uncle.clone()]);

            consensus.validate_block_pre_execution(&block).unwrap();
            post_validate(&consensus, &block).unwrap();
            let err =
                consensus.validate_header(&SealedHeader::seal_slow(uncle.clone())).unwrap_err();
            assert_matches!(
                etc_error(&err),
                EtcConsensusError::RequiredBlockHashMismatch { number: 9, .. },
                "{source:?}",
            );
        }
    }

    #[test]
    fn required_blocks_a_required_block_is_enforced_by_header_range_validation() {
        // Reth's header downloaders, every source: `validate_header_range` runs the seal-free half
        // of `validate_header` on every header, so a range with a wrong block at a required number
        // is refused whole.
        let plain = consensus();
        let chain = chain_of(&plain, 8);
        let sibling = child(&plain, &chain[3], 14, 7, &[]);
        for source in SOURCES {
            let consensus = required_by(source, chain[4].number, chain[4].hash());

            consensus.validate_header_range(&chain[2..6]).unwrap();
            let err =
                consensus.validate_header_range(&[chain[3].clone(), sibling.clone()]).unwrap_err();
            let message = err.to_string();
            assert!(message.contains("must have hash"), "{source:?}: {message}");
            assert!(message.contains(&format!("{}", sibling.hash())), "{source:?}: {message}");
        }
    }

    #[test]
    fn required_blocks_a_consensus_without_them_applies_every_other_rule() {
        // `without_required_blocks` is what the driver's ancestor fetch validates with: the same
        // header rules (here the zero difficulty) and parent rules, but a header at a required
        // number with another hash passes, singly and in a range; the original is unchanged.
        let plain = consensus();
        let chain = chain_of(&plain, 8);
        let sibling = child(&plain, &chain[3], 14, 7, &[]);
        for source in SOURCES {
            let strict = required_by(source, chain[4].number, chain[4].hash());
            let lenient = strict.without_required_blocks();
            assert!(strict.required_blocks().excludes(sibling.number, sibling.hash()).is_some());
            assert!(lenient.required_blocks().is_empty());
            assert!(strict.validate_header(&sibling).is_err());
            lenient.validate_header(&sibling).unwrap();
            lenient.validate_header_range(&[chain[3].clone(), sibling.clone()]).unwrap();
            // Still every other rule.
            let zero = SealedHeader::seal_slow(Header {
                difficulty: U256::ZERO,
                ..sibling.clone_header()
            });
            let err = lenient.validate_header(&zero).unwrap_err();
            assert_matches!(etc_error(&err), EtcConsensusError::ZeroDifficulty, "{source:?}");
            // It shares the caches of the original: the same ancestor lookup.
            strict.set_ancestor_lookup(AncestorLookup::new(|_| None));
            assert!(lenient.ancestors.get().is_some(), "{source:?}");
        }
    }

    #[test]
    fn required_blocks_new_defaults_to_what_the_chain_spec_alone_gives() {
        // `EtcConsensus::new` (the offline commands, `retc import`, `retc stage`) requires the
        // chain spec's pins and its built-in checkpoint, the checkpoint unless
        // `RETC_NO_CHECKPOINT` disables it; no operator block can reach it.
        let _env = crate::required::tests::TEST_ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // SAFETY: serialised with every other reader of the variable in this crate's tests.
        unsafe { std::env::remove_var(crate::required::NO_CHECKPOINT_ENV) };
        for spec in [CLASSIC.clone(), etc_chainspec::MORDOR.clone()] {
            let policy = SealCheckPolicy::Sampled { interval: u64::MAX, full_from: u64::MAX };
            let consensus = EtcConsensus::new(spec.clone()).with_seal_policy(policy);
            let required = consensus.required_blocks();
            let (number, hash) = spec.params.checkpoint.unwrap();
            assert_eq!(required.at(number), Some(hash));
            for (number, hash) in &spec.params.required_block_hashes {
                assert_eq!(required.at(*number), Some(*hash));
            }
            for (number, hash) in &spec.params.checkpoint_ladder {
                assert_eq!(required.at(*number), Some(*hash));
            }
            assert!(!spec.params.checkpoint_ladder.is_empty());
            assert_eq!(
                required.len(),
                spec.params.required_block_hashes.len() + 1 + spec.params.checkpoint_ladder.len()
            );
            // And it is enforced by `validate_header`.
            let header = SealedHeader::seal_slow(Header {
                number,
                difficulty: U256::from(1),
                gas_limit: 5000,
                ..Default::default()
            });
            let err = consensus.validate_header(&header).unwrap_err();
            assert_matches!(
                etc_error(&err),
                EtcConsensusError::RequiredBlockHashMismatch { number: n, .. } if *n == number
            );
            // A header at a rung of the ladder with another hash is refused the same way, at the
            // lowest and at the highest rung.
            for rung in
                [spec.params.checkpoint_ladder.first(), spec.params.checkpoint_ladder.last()]
            {
                let (rung, required_hash) = *rung.unwrap();
                let header = SealedHeader::seal_slow(Header {
                    number: rung,
                    difficulty: U256::from(1),
                    gas_limit: 5000,
                    ..Default::default()
                });
                assert_ne!(header.hash(), required_hash);
                let err = consensus.validate_header(&header).unwrap_err();
                assert_matches!(
                    etc_error(&err),
                    EtcConsensusError::RequiredBlockHashMismatch { number: n, expected, .. }
                        if *n == rung && *expected == required_hash
                );
            }
        }
        unsafe { std::env::set_var(crate::required::NO_CHECKPOINT_ENV, "1") };
        let without = EtcConsensus::new(CLASSIC.clone());
        unsafe { std::env::remove_var(crate::required::NO_CHECKPOINT_ENV) };
        assert_eq!(without.required_blocks().len(), CLASSIC.params.required_block_hashes.len());
        assert_eq!(without.required_blocks().at(CLASSIC.params.checkpoint.unwrap().0), None);
        // The ladder goes with the checkpoint.
        for (number, _) in &CLASSIC.params.checkpoint_ladder {
            assert_eq!(without.required_blocks().at(*number), None);
        }
        // A chain spec with neither requires nothing.
        let mut bare = (**CLASSIC).clone();
        bare.params.required_block_hashes = Default::default();
        bare.params.checkpoint = None;
        assert!(EtcConsensus::new(Arc::new(bare)).required_blocks().is_empty());
    }

    /// The Wasp rules of ECIP-1131 (test cases 1, 4, 5, 7, 11, 12 and 13).
    mod wasp {
        use super::*;
        use etc_chainspec::{EtcForkBlocks, MORDOR};

        /// Wasp's first block on a Mordor-like chain.
        const WASP: u64 = 2;

        fn consensus() -> EtcConsensus<EtcChainSpec> {
            let blocks = EtcForkBlocks { wasp: Some(WASP), ..EtcForkBlocks::mordor() };
            let spec = EtcChainSpec::new(
                MORDOR.inner.chain,
                MORDOR.inner.genesis.clone(),
                blocks,
                MORDOR.params.clone(),
            );
            EtcConsensus::with_required(Arc::new(spec), RequiredBlocks::none())
                .with_seal_policy(SealCheckPolicy::Off)
        }

        /// A block at `number` with `gas_limit` and `base_fee`, and its parent.
        fn pair(
            consensus: &EtcConsensus<EtcChainSpec>,
            number: u64,
            gas_limit: u64,
            base_fee: Option<u64>,
        ) -> (SealedHeader, SealedHeader) {
            let parent = SealedHeader::seal_slow(Header {
                number: number - 1,
                timestamp: 1_000,
                gas_limit: 8_000_000,
                difficulty: U256::from(131_072),
                base_fee_per_gas: consensus
                    .chain_spec
                    .is_wasp_active_at_block(number - 1)
                    .then_some(0),
                ..Default::default()
            });
            let header = SealedHeader::seal_slow(Header {
                parent_hash: parent.hash(),
                number,
                timestamp: 1_013,
                gas_limit,
                difficulty: consensus.next_difficulty(parent.header(), 1_013),
                base_fee_per_gas: base_fee,
                ..Default::default()
            });
            (header, parent)
        }

        fn validate(
            consensus: &EtcConsensus<EtcChainSpec>,
            (header, parent): &(SealedHeader, SealedHeader),
        ) -> Result<(), ConsensusError> {
            consensus.validate_header(header)?;
            consensus.validate_header_against_parent(header, parent)
        }

        #[test]
        fn the_first_block_carries_a_zero_base_fee_and_its_parent_none() {
            let consensus = consensus();
            validate(&consensus, &pair(&consensus, WASP, 8_000_000, Some(0))).unwrap();
            validate(&consensus, &pair(&consensus, WASP + 1, 8_000_000, Some(0))).unwrap();
        }

        #[test]
        fn another_base_fee_or_none_is_invalid_from_the_fork() {
            let consensus = consensus();
            for number in [WASP, WASP + 1] {
                assert_matches!(
                    validate(&consensus, &pair(&consensus, number, 8_000_000, Some(1))),
                    Err(ConsensusError::BaseFeeDiff(GotExpected { got: 1, expected: 0 }))
                );
                assert_matches!(
                    validate(&consensus, &pair(&consensus, number, 8_000_000, None)),
                    Err(ConsensusError::BaseFeeMissing)
                );
            }
        }

        #[test]
        fn a_base_fee_before_the_fork_is_invalid() {
            let consensus = consensus();
            let err =
                validate(&consensus, &pair(&consensus, WASP - 1, 8_000_000, Some(0))).unwrap_err();
            assert_matches!(etc_error(&err), EtcConsensusError::BaseFeeUnexpected);
            validate(&consensus, &pair(&consensus, WASP - 1, 8_000_000, None)).unwrap();
        }

        #[test]
        fn the_gas_limit_is_not_doubled_at_the_fork() {
            // The parent has 8,000,000: the bound is 7,812 either way.
            let consensus = consensus();
            for gas_limit in [7_992_189, 8_000_000, 8_007_811] {
                validate(&consensus, &pair(&consensus, WASP, gas_limit, Some(0))).unwrap();
            }
            for gas_limit in [7_992_188, 8_007_812, 16_000_000] {
                let result = validate(&consensus, &pair(&consensus, WASP, gas_limit, Some(0)));
                assert_matches!(
                    result,
                    Err(ConsensusError::GasLimitInvalidIncrease { .. } |
                        ConsensusError::GasLimitInvalidDecrease { .. }),
                    "gas limit {gas_limit}"
                );
            }
        }

        #[test]
        fn later_header_fields_are_invalid_at_the_fork() {
            // 17, 18, 20 and 21 items: the fields after the base fee.
            let consensus = consensus();
            let (header, parent) = pair(&consensus, WASP, 8_000_000, Some(0));
            let header = header.into_header();
            let shapes = [
                Header { withdrawals_root: Some(EMPTY_ROOT_HASH), ..header.clone() },
                Header {
                    withdrawals_root: Some(EMPTY_ROOT_HASH),
                    blob_gas_used: Some(0),
                    excess_blob_gas: Some(0),
                    ..header.clone()
                },
                Header {
                    withdrawals_root: Some(EMPTY_ROOT_HASH),
                    blob_gas_used: Some(0),
                    excess_blob_gas: Some(0),
                    parent_beacon_block_root: Some(B256::ZERO),
                    ..header.clone()
                },
                Header {
                    withdrawals_root: Some(EMPTY_ROOT_HASH),
                    blob_gas_used: Some(0),
                    excess_blob_gas: Some(0),
                    parent_beacon_block_root: Some(B256::ZERO),
                    requests_hash: Some(B256::ZERO),
                    ..header
                },
            ];
            for shape in shapes {
                let sealed = SealedHeader::seal_slow(shape);
                assert_matches!(
                    validate(&consensus, &(sealed, parent.clone())),
                    Err(ConsensusError::WithdrawalsRootUnexpected)
                );
            }
        }

        #[test]
        fn withdrawals_in_the_body_are_invalid() {
            let consensus = consensus();
            let (header, _) = pair(&consensus, WASP, 8_000_000, Some(0));
            let body = BlockBody {
                transactions: Vec::new(),
                ommers: Vec::new(),
                withdrawals: Some(Default::default()),
            };
            let header = Header {
                ommers_hash: calculate_ommers_root::<Header>(&[]),
                transactions_root: EMPTY_ROOT_HASH,
                ..header.into_header()
            };
            let block = SealedBlock::seal_slow(Block { header, body });
            assert_matches!(
                consensus.validate_block_pre_execution(&block),
                Err(ConsensusError::BodyWithdrawalsUnexpected)
            );
        }

        #[test]
        fn an_uncle_follows_the_rules_of_its_own_number() {
            let consensus = consensus();
            let (block, _) = pair(&consensus, WASP + 1, 8_000_000, Some(0));
            let uncle = |number, base_fee| Header {
                number,
                gas_limit: 8_000_000,
                difficulty: U256::from(131_072),
                base_fee_per_gas: base_fee,
                ..Default::default()
            };
            let body = |uncle: Header| BlockBody { ommers: vec![uncle], ..Default::default() };
            // Before the fork without a base fee, from it with a zero one.
            consensus.validate_content(&block, &body(uncle(WASP - 1, None))).unwrap();
            consensus.validate_content(&block, &body(uncle(WASP, Some(0)))).unwrap();
            for (number, base_fee) in [(WASP - 1, Some(0)), (WASP, None), (WASP, Some(1))] {
                let err =
                    consensus.validate_content(&block, &body(uncle(number, base_fee))).unwrap_err();
                assert_matches!(etc_error(&err), EtcConsensusError::UncleHeader { .. });
            }
        }
    }
}

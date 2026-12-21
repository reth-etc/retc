//! The required blocks: one set of `number = hash` pairs the node holds every chain to, built at
//! startup from the chain spec's pins, the release checkpoint with its ladder (one ancestor every
//! 50,000 blocks) and the operator's `--required-block-hashes`.
//! [`EtcConsensus`](crate::EtcConsensus) holds it and the node's driver reads it from there. Two
//! sources that name different hashes for one number are a startup error ([`RequiredBlocksError`]).
//!
//! Design: `docs/architecture/sync.md`, section "Required blocks".

use alloy_eips::BlockNumHash;
use alloy_primitives::B256;
use etc_chainspec::EtcHardforks;
use reth_chainspec::EthChainSpec;
use reth_primitives_traits::SealedHeader;
use std::{fmt, sync::Arc};
use tracing::info;

/// The environment variable that disables the built-in checkpoint and its ladder, the same switch
/// as `--etc.no-checkpoint`. It is the only way to disable it for the commands that take no
/// `retc node` flags (`retc import`, `retc stage`, ...).
pub const NO_CHECKPOINT_ENV: &str = "RETC_NO_CHECKPOINT";

/// Whether the value of [`NO_CHECKPOINT_ENV`] switches the checkpoint off, with the spellings
/// clap's boolean flags accept (`1`, `true`, `yes`, `on`, `y`, `t`, in any case).
pub fn is_no_checkpoint(value: &str) -> bool {
    matches!(value.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on" | "y" | "t")
}

/// Whether [`NO_CHECKPOINT_ENV`] is set in the environment to a value that disables the
/// checkpoint.
pub fn checkpoint_disabled_by_env() -> bool {
    std::env::var(NO_CHECKPOINT_ENV).is_ok_and(|value| is_no_checkpoint(&value))
}

/// Where a required block comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequiredSource {
    /// A pin of the chain spec.
    Pin,
    /// The checkpoint built into this release.
    Checkpoint,
    /// A rung of the ladder built into this release with the checkpoint.
    Ladder,
    /// The operator's `--required-block-hashes`.
    Operator,
}

impl fmt::Display for RequiredSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Pin => "the chain spec's pin",
            Self::Checkpoint => "the built-in checkpoint",
            Self::Ladder => "the built-in checkpoint's ladder",
            Self::Operator => "--required-block-hashes",
        })
    }
}

/// Blocks the node requires the canonical chain to contain: `number = hash` pairs. Sorted by
/// number, one hash for each, cheap to share ([`Arc`]); empty means nothing is required. Built by
/// [`Self::from_sources`] or [`Self::of_chain_spec`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RequiredBlocks {
    blocks: Arc<[BlockNumHash]>,
}

/// Two required blocks give different hashes for the same number: no chain can satisfy both.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("required blocks conflict at block {number}: {first} and {second}")]
pub struct RequiredBlocksConflict {
    /// The number both blocks are required at.
    pub number: u64,
    /// The hash given first.
    pub first: B256,
    /// The hash given later.
    pub second: B256,
}

/// A required block at number 0 whose hash is not the chain's genesis hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "required block 0 is {required}, but the genesis hash of this chain is {genesis}: \
     fix or remove the pair for block 0"
)]
pub struct GenesisMismatch {
    /// The hash required at number 0.
    pub required: B256,
    /// The chain spec's genesis hash.
    pub genesis: B256,
}

/// Why the required blocks of a node cannot be built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequiredBlocksError {
    /// Two sources (or two pairs of one) name different hashes for one number.
    Conflict {
        /// The number both name.
        number: u64,
        /// The source that named it first and the hash it gave.
        first: (RequiredSource, B256),
        /// The source that named it later and the hash it gave.
        second: (RequiredSource, B256),
    },
    /// A source requires block 0 to be something else than the chain's genesis.
    Genesis {
        /// The source of the pair.
        source: RequiredSource,
        /// What it requires and what the genesis is.
        mismatch: GenesisMismatch,
    },
}

impl fmt::Display for RequiredBlocksError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict {
                number,
                first: (first, first_hash),
                second: (second, second_hash),
            } => {
                write!(
                    f,
                    "required blocks conflict at block {number}: {first} requires {first_hash} \
                     and {second} requires {second_hash}"
                )?;
                let built_in = |source: &RequiredSource| {
                    matches!(source, RequiredSource::Checkpoint | RequiredSource::Ladder)
                };
                if built_in(first) || built_in(second) {
                    write!(
                        f,
                        ". The checkpoint and its ladder were taken from public endpoints that \
                         agree on them. If you are sure of your hash, pass --etc.no-checkpoint \
                         (or set {NO_CHECKPOINT_ENV}=1) to disable the built-in checkpoint and \
                         its ladder and keep your own required blocks; otherwise remove your \
                         pair for block {number}"
                    )?;
                }
                Ok(())
            }
            Self::Genesis { source, mismatch } => write!(
                f,
                "{source} requires block 0 to be {}, but the genesis hash of this chain is {}: \
                 fix or remove the pair for block 0",
                mismatch.required, mismatch.genesis
            ),
        }
    }
}

impl std::error::Error for RequiredBlocksError {}

/// What became of the chain's built-in checkpoint at startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointState {
    /// The chain has none: a custom genesis, or a release cut without one.
    Absent,
    /// The chain has one and the operator disabled it: neither it nor its ladder is required.
    Disabled(BlockNumHash),
    /// The built-in checkpoint and its ladder are required.
    InForce {
        /// The block.
        block: BlockNumHash,
        /// The operator named the same block in `--required-block-hashes` too.
        also_required_by_operator: bool,
        /// How many rungs of the ladder are required below the checkpoint.
        ladder_rungs: usize,
    },
}

impl CheckpointState {
    /// Logs the checkpoint (and the size of its ladder) in force, or that there is none or it is
    /// disabled.
    pub fn log(&self) {
        match *self {
            Self::Absent => {
                info!(target: "reth::cli", "No built-in checkpoint for this chain");
            }
            Self::Disabled(block) => {
                info!(
                    target: "reth::cli",
                    number = block.number,
                    hash = %block.hash,
                    "The built-in checkpoint and its ladder are disabled (--etc.no-checkpoint or RETC_NO_CHECKPOINT)"
                );
            }
            Self::InForce { block, also_required_by_operator, ladder_rungs } => {
                info!(
                    target: "reth::cli",
                    number = block.number,
                    hash = %block.hash,
                    ladder_rungs,
                    source = if also_required_by_operator {
                        "built-in, also in --required-block-hashes"
                    } else {
                        "built-in"
                    },
                    "Checkpoint in force: the chain must hold this block"
                );
            }
        }
    }
}

/// Two pairs that disagree on a number, with what `S` says about where each came from.
type Disagreement<S> = (u64, (S, B256), (S, B256));

/// Merges `pairs` (one hash for each number, the same pair twice counting once, sorted by number)
/// or returns the first two that disagree.
fn merge<S: Copy>(
    pairs: impl IntoIterator<Item = (S, BlockNumHash)>,
) -> Result<Arc<[BlockNumHash]>, Disagreement<S>> {
    let mut blocks: Vec<(S, BlockNumHash)> = Vec::new();
    for (source, pair) in pairs {
        match blocks.iter().find(|(_, known)| known.number == pair.number) {
            Some((known_source, known)) if known.hash != pair.hash => {
                return Err((pair.number, (*known_source, known.hash), (source, pair.hash)));
            }
            Some(_) => {}
            None => blocks.push((source, pair)),
        }
    }
    let mut blocks: Vec<BlockNumHash> = blocks.into_iter().map(|(_, pair)| pair).collect();
    blocks.sort_by_key(|block| block.number);
    Ok(blocks.into())
}

impl RequiredBlocks {
    /// Nothing required.
    pub fn none() -> Self {
        Self::default()
    }

    /// The required blocks `pairs`. The same pair twice counts once; two hashes for one number is
    /// an error. Sources are not known here: [`Self::from_sources`] builds the set of a node.
    pub fn new(
        pairs: impl IntoIterator<Item = BlockNumHash>,
    ) -> Result<Self, RequiredBlocksConflict> {
        merge(pairs.into_iter().map(|pair| ((), pair))).map(|blocks| Self { blocks }).map_err(
            |(number, (_, first), (_, second))| RequiredBlocksConflict { number, first, second },
        )
    }

    /// The set of a node: the chain spec's pins, the built-in checkpoint and its ladder unless
    /// `checkpoint_disabled`, and the operator's pairs, with what became of the checkpoint for
    /// the log. Two sources naming different hashes at one number are a
    /// [`RequiredBlocksError::Conflict`], and a pair at block 0 that is not the genesis hash a
    /// [`RequiredBlocksError::Genesis`]; the same pair from several sources counts once.
    pub fn from_sources<C: EthChainSpec + EtcHardforks>(
        spec: &C,
        checkpoint_disabled: bool,
        operator: impl IntoIterator<Item = BlockNumHash>,
    ) -> Result<(Self, CheckpointState), RequiredBlocksError> {
        let pair = |(number, hash): (u64, B256)| BlockNumHash { number, hash };
        let operator: Vec<BlockNumHash> = operator.into_iter().collect();
        let mut sourced: Vec<(RequiredSource, BlockNumHash)> = spec
            .required_block_pins()
            .into_iter()
            .map(|block| (RequiredSource::Pin, pair(block)))
            .collect();
        let state = match spec.release_checkpoint().map(pair) {
            None => CheckpointState::Absent,
            Some(block) if checkpoint_disabled => CheckpointState::Disabled(block),
            Some(block) => {
                let also_required_by_operator =
                    operator.iter().any(|pair| pair.number == block.number);
                sourced.push((RequiredSource::Checkpoint, block));
                let ladder = spec.release_checkpoint_ladder();
                let ladder_rungs = ladder.len();
                sourced.extend(ladder.into_iter().map(|rung| (RequiredSource::Ladder, pair(rung))));
                CheckpointState::InForce { block, also_required_by_operator, ladder_rungs }
            }
        };
        sourced.extend(operator.into_iter().map(|pair| (RequiredSource::Operator, pair)));

        let genesis = spec.genesis_hash();
        for (source, pair) in &sourced {
            if pair.number == 0 && pair.hash != genesis {
                let mismatch = GenesisMismatch { required: pair.hash, genesis };
                return Err(RequiredBlocksError::Genesis { source: *source, mismatch });
            }
        }
        let blocks = merge(sourced).map_err(|(number, first, second)| {
            RequiredBlocksError::Conflict { number, first, second }
        })?;
        Ok((Self { blocks }, state))
    }

    /// The blocks that vouch for the seals below them: the built-in pins, checkpoint and ladder
    /// when the checkpoint is `InForce`, never the operator's. Empty otherwise.
    pub fn trusted<C: EthChainSpec + EtcHardforks>(
        spec: &C,
        checkpoint: &CheckpointState,
    ) -> Result<Self, RequiredBlocksError> {
        match checkpoint {
            CheckpointState::InForce { .. } => {
                Self::from_sources(spec, false, []).map(|(blocks, _)| blocks)
            }
            _ => Ok(Self::none()),
        }
    }

    /// What the chain spec alone requires: its pins and its built-in checkpoint with its ladder
    /// (left out when `RETC_NO_CHECKPOINT` says so, [`checkpoint_disabled_by_env`]). It is the set
    /// of [`EtcConsensus::new`](crate::EtcConsensus::new).
    pub fn of_chain_spec<C: EthChainSpec + EtcHardforks>(
        spec: &C,
    ) -> Result<Self, RequiredBlocksError> {
        Self::from_sources(spec, checkpoint_disabled_by_env(), []).map(|(required, _)| required)
    }

    /// Whether the pair at number 0, if there is one, is the genesis hash `genesis` of the chain
    /// the node runs: a pair that says otherwise names a block no chain of this network has, which
    /// is an operator error.
    pub fn check_genesis(&self, genesis: B256) -> Result<(), GenesisMismatch> {
        match self.at(0) {
            Some(required) if required != genesis => Err(GenesisMismatch { required, genesis }),
            _ => Ok(()),
        }
    }

    /// Whether nothing is required.
    pub fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    /// How many blocks are required.
    pub fn len(&self) -> usize {
        self.blocks.len()
    }

    /// The required blocks, ascending by number.
    pub fn as_slice(&self) -> &[BlockNumHash] {
        &self.blocks
    }

    /// The hash required at `number`, if any.
    pub fn at(&self, number: u64) -> Option<B256> {
        self.blocks
            .binary_search_by_key(&number, |block| block.number)
            .ok()
            .map(|index| self.blocks[index].hash)
    }

    /// The required blocks numbered `number` or less.
    pub fn up_to(&self, number: u64) -> &[BlockNumHash] {
        &self.blocks[..self.blocks.partition_point(|block| block.number <= number)]
    }

    /// The hash required at `number` when `hash` is another one: `block` at `number` is excluded.
    /// `None` when nothing is required at `number` or `hash` is the required one.
    pub fn excludes(&self, number: u64, hash: B256) -> Option<B256> {
        self.at(number).filter(|required| *required != hash)
    }

    /// The first (lowest) header of `headers`, a run of consecutive headers ascending by number,
    /// that is at a required number with another hash: `(number, required hash, found hash)`.
    pub fn conflict_in(&self, headers: &[SealedHeader]) -> Option<(u64, B256, B256)> {
        self.conflicts_in(headers).next()
    }

    /// Every header of `headers` (as for [`Self::conflict_in`]) that is at a required number with
    /// another hash, ascending: `(number, required hash, found hash)`.
    pub fn conflicts_in<'a>(
        &'a self,
        headers: &'a [SealedHeader],
    ) -> impl Iterator<Item = (u64, B256, B256)> + 'a {
        let first = headers.first().map_or(0, |header| header.number);
        let last = headers.last().map_or(0, |header| header.number);
        let start = if headers.is_empty() {
            self.blocks.len()
        } else {
            self.blocks.partition_point(|block| block.number < first)
        };
        self.blocks[start..].iter().take_while(move |block| block.number <= last).filter_map(
            move |block| {
                // The run is consecutive, but this is a defence: find by number.
                let index = usize::try_from(block.number - first).ok()?;
                let header = headers.get(index).filter(|header| header.number == block.number)?;
                (header.hash() != block.hash).then(|| (block.number, block.hash, header.hash()))
            },
        )
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use alloy_consensus::Header;
    use etc_chainspec::{EtcChainSpec, CLASSIC, MORDOR};
    use std::assert_matches;

    /// Serialises the tests that read or write [`NO_CHECKPOINT_ENV`] (`EtcConsensus::new` reads
    /// it, so every test that builds one holds it while it does), so the one that sets it never
    /// shows a disabled checkpoint to another.
    pub(crate) static TEST_ENV: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn hash(byte: u8) -> B256 {
        B256::repeat_byte(byte)
    }

    fn pair(number: u64, byte: u8) -> BlockNumHash {
        BlockNumHash::new(number, hash(byte))
    }

    /// Mordor's rules and genesis with exactly the pins `pins` and the checkpoint `checkpoint`
    /// (and no ladder).
    fn spec(pins: &[(u64, u8)], checkpoint: Option<(u64, u8)>) -> EtcChainSpec {
        spec_with_ladder(pins, checkpoint, &[])
    }

    /// [`spec`] with the ladder `ladder` under the checkpoint.
    fn spec_with_ladder(
        pins: &[(u64, u8)],
        checkpoint: Option<(u64, u8)>,
        ladder: &[(u64, u8)],
    ) -> EtcChainSpec {
        let mut spec = (**MORDOR).clone();
        spec.params.required_block_hashes =
            pins.iter().map(|&(number, byte)| (number, hash(byte))).collect();
        spec.params.checkpoint = checkpoint.map(|(number, byte)| (number, hash(byte)));
        spec.params.checkpoint_ladder =
            ladder.iter().map(|&(number, byte)| (number, hash(byte))).collect();
        spec
    }

    fn build(
        spec: &EtcChainSpec,
        disabled: bool,
        operator: &[BlockNumHash],
    ) -> Result<(RequiredBlocks, CheckpointState), RequiredBlocksError> {
        RequiredBlocks::from_sources(spec, disabled, operator.iter().copied())
    }

    #[test]
    fn a_required_block_zero_that_is_not_the_genesis_is_an_operator_error() {
        let genesis = hash(7);
        assert_eq!(RequiredBlocks::none().check_genesis(genesis), Ok(()));
        assert_eq!(RequiredBlocks::new([pair(5, 1)]).unwrap().check_genesis(genesis), Ok(()));
        assert_eq!(
            RequiredBlocks::new([pair(0, 7), pair(5, 1)]).unwrap().check_genesis(genesis),
            Ok(())
        );
        let err = RequiredBlocks::new([pair(5, 2), pair(0, 1)]).unwrap().check_genesis(genesis);
        assert_eq!(err, Err(GenesisMismatch { required: hash(1), genesis }));
        let message = err.unwrap_err().to_string();
        assert!(message.contains("required block 0") && message.contains("genesis"), "{message}");
    }

    #[test]
    fn required_blocks_are_sorted_and_looked_up_by_number() {
        let required = RequiredBlocks::new([pair(30, 3), pair(10, 1), pair(20, 2), pair(10, 1)])
            .expect("the same pair twice is not a conflict");
        assert_eq!(required.len(), 3);
        assert_eq!(required.as_slice(), [pair(10, 1), pair(20, 2), pair(30, 3)]);
        assert_eq!(required.at(20), Some(hash(2)));
        assert_eq!(required.at(21), None);
        assert_eq!(required.up_to(19), [pair(10, 1)]);
        assert_eq!(required.up_to(30).len(), 3);
        assert!(required.up_to(9).is_empty());
        assert_eq!(required.excludes(20, hash(9)), Some(hash(2)));
        assert_eq!(required.excludes(20, hash(2)), None);
        assert_eq!(required.excludes(21, hash(9)), None);
        assert!(RequiredBlocks::none().is_empty());
        assert_eq!(RequiredBlocks::none().excludes(0, B256::ZERO), None);
    }

    #[test]
    fn required_blocks_with_two_hashes_for_one_number_are_refused() {
        let err = RequiredBlocks::new([pair(5, 1), pair(7, 2), pair(5, 3)]).unwrap_err();
        assert_eq!(err, RequiredBlocksConflict { number: 5, first: hash(1), second: hash(3) });
        assert!(err.to_string().contains("block 5"));
    }

    /// `count` consecutive headers from number `first`, different for each `salt`.
    fn run(first: u64, count: u64, salt: u64) -> Vec<SealedHeader> {
        (first..first + count)
            .map(|number| {
                SealedHeader::seal_slow(Header { number, nonce: salt.into(), ..Default::default() })
            })
            .collect()
    }

    #[test]
    fn required_blocks_find_the_lowest_conflict_in_a_run_of_headers() {
        let chain = run(0, 12, 0);
        let run = &chain[4..];
        let right = |number: u64| BlockNumHash::new(number, chain[number as usize].hash());
        let wrong = |number: u64| BlockNumHash::new(number, hash(0xee));
        // Below, above and inside the run, right ones: nothing.
        let fine = RequiredBlocks::new([right(2), right(6), right(11), wrong(40)]).unwrap();
        assert_eq!(fine.conflict_in(run), None);
        // The lowest wrong one inside the run decides.
        let required = RequiredBlocks::new([wrong(2), right(5), wrong(9), wrong(7)]).unwrap();
        assert_eq!(required.conflict_in(run), Some((7, hash(0xee), chain[7].hash())));
        assert_eq!(required.conflicts_in(run).count(), 2);
        assert_eq!(required.conflict_in(&[]), None);
        assert_eq!(RequiredBlocks::none().conflict_in(run), None);
    }

    #[test]
    fn the_sources_are_united_and_the_same_hash_from_several_is_fine() {
        // Pins, the checkpoint and the operator's blocks, in one set sorted by number.
        let spec = spec(&[(100, 1), (200, 2)], Some((500, 5)));
        let (required, state) = build(&spec, false, &[pair(300, 3)]).unwrap();
        assert_eq!(required.as_slice(), [pair(100, 1), pair(200, 2), pair(300, 3), pair(500, 5)]);
        assert_eq!(
            state,
            CheckpointState::InForce {
                block: pair(500, 5),
                also_required_by_operator: false,
                ladder_rungs: 0
            }
        );
        // The operator naming a pin or the checkpoint again, with the same hash, adds nothing.
        let (required, state) = build(&spec, false, &[pair(100, 1), pair(500, 5)]).unwrap();
        assert_eq!(required.as_slice(), [pair(100, 1), pair(200, 2), pair(500, 5)]);
        assert_eq!(
            state,
            CheckpointState::InForce {
                block: pair(500, 5),
                also_required_by_operator: true,
                ladder_rungs: 0
            }
        );
        // The checkpoint alone excludes any other hash at its number.
        let (required, _) = build(&self::spec(&[], Some((500, 5))), false, &[]).unwrap();
        assert_eq!(required.as_slice(), [pair(500, 5)]);
        assert_eq!(required.excludes(500, hash(6)), Some(hash(5)));
        assert_eq!(required.excludes(499, hash(6)), None);
    }

    #[test]
    fn two_sources_that_name_different_hashes_are_refused_naming_both() {
        use RequiredSource::{Checkpoint, Operator, Pin};
        let with = spec(&[(100, 1)], Some((500, 5)));
        // The operator against a pin.
        let err = build(&with, false, &[pair(100, 9)]).unwrap_err();
        assert_eq!(
            err,
            RequiredBlocksError::Conflict {
                number: 100,
                first: (Pin, hash(1)),
                second: (Operator, hash(9))
            }
        );
        let message = err.to_string();
        assert!(message.contains("conflict at block 100"), "{message}");
        assert!(
            message.contains("the chain spec's pin") && message.contains("--required-block-hashes"),
            "{message}"
        );
        assert!(!message.contains("--etc.no-checkpoint"), "{message}");
        // The operator against the checkpoint, with the way out in the message.
        let err = build(&with, false, &[pair(500, 6)]).unwrap_err();
        assert_eq!(
            err,
            RequiredBlocksError::Conflict {
                number: 500,
                first: (Checkpoint, hash(5)),
                second: (Operator, hash(6))
            }
        );
        let message = err.to_string();
        assert!(message.contains("block 500"), "{message}");
        assert!(message.contains("the built-in checkpoint"), "{message}");
        assert!(message.contains("--etc.no-checkpoint"), "{message}");
        assert!(message.contains("RETC_NO_CHECKPOINT"), "{message}");
        // A pin against the checkpoint (a chain spec that contradicts itself).
        let err = build(&spec(&[(500, 4)], Some((500, 5))), false, &[]).unwrap_err();
        assert_eq!(
            err,
            RequiredBlocksError::Conflict {
                number: 500,
                first: (Pin, hash(4)),
                second: (Checkpoint, hash(5))
            }
        );
        // Two pairs of the operator's own.
        let err = build(&with, false, &[pair(7, 1), pair(7, 2)]).unwrap_err();
        assert!(err.to_string().contains("conflict at block 7"), "{err}");
        assert_matches!(
            err,
            RequiredBlocksError::Conflict { first: (Operator, _), second: (Operator, _), .. }
        );
    }

    #[test]
    fn a_disabled_checkpoint_is_not_required_and_conflicts_with_nothing() {
        let with = spec(&[(100, 1)], Some((500, 5)));
        let (required, state) = build(&with, true, &[pair(500, 6)]).unwrap();
        assert_eq!(required.as_slice(), [pair(100, 1), pair(500, 6)]);
        assert_eq!(state, CheckpointState::Disabled(pair(500, 5)));
        // A pin still conflicts with the operator when the checkpoint is off.
        assert!(build(&with, true, &[pair(100, 9)]).is_err());
        let (required, _) = build(&spec(&[], Some((500, 5))), true, &[]).unwrap();
        assert!(required.is_empty());
    }

    #[test]
    fn a_chain_without_a_checkpoint_changes_nothing() {
        for disabled in [false, true] {
            let (required, state) = build(&spec(&[], None), disabled, &[pair(100, 1)]).unwrap();
            assert_eq!(required.as_slice(), [pair(100, 1)]);
            assert_eq!(state, CheckpointState::Absent);
        }
        let (required, _) = build(&spec(&[], None), false, &[]).unwrap();
        assert!(required.is_empty());
    }

    #[test]
    fn block_zero_must_be_the_genesis_whoever_names_it() {
        // A pair at number 0 is held to the chain's genesis hash; the genesis itself is a valid
        // pair and is then a required block like any other.
        let plain = spec(&[], None);
        let genesis = plain.genesis_hash();
        let at_zero = BlockNumHash { number: 0, hash: genesis };
        let (required, _) = build(&plain, false, &[at_zero]).unwrap();
        assert_eq!(required.as_slice(), [at_zero]);
        assert_eq!(required.excludes(0, hash(1)), Some(genesis));
        assert_eq!(required.excludes(0, genesis), None);
        let err = build(&plain, false, &[pair(0, 1)]).unwrap_err();
        assert_matches!(err, RequiredBlocksError::Genesis { source: RequiredSource::Operator, .. });
        assert!(err.to_string().contains("--required-block-hashes"), "{err}");
        assert!(err.to_string().contains("genesis hash"), "{err}");
        let err = build(&spec(&[], Some((0, 5))), false, &[]).unwrap_err();
        assert_matches!(
            err,
            RequiredBlocksError::Genesis { source: RequiredSource::Checkpoint, .. }
        );
        let err = build(&spec(&[(0, 5)], None), false, &[]).unwrap_err();
        assert_matches!(err, RequiredBlocksError::Genesis { source: RequiredSource::Pin, .. });
        // A disabled checkpoint at 0 is not required, so it is not compared with the genesis.
        let (required, state) = build(&spec(&[], Some((0, 5))), true, &[]).unwrap();
        assert!(required.is_empty());
        assert_eq!(state, CheckpointState::Disabled(pair(0, 5)));
    }

    #[test]
    fn the_built_in_networks_have_pins_and_a_checkpoint_that_agree() {
        for (spec, pins) in [(&**CLASSIC, 2), (&**MORDOR, 2)] {
            let (required, state) = build(spec, false, &[]).unwrap();
            let rungs = spec.params.checkpoint_ladder.len();
            assert!(rungs > 0);
            assert_eq!(required.len(), pins + 1 + rungs);
            let checkpoint = spec.params.checkpoint.unwrap();
            assert_eq!(required.at(checkpoint.0), Some(checkpoint.1));
            assert_matches!(
                state,
                CheckpointState::InForce { ladder_rungs, .. } if ladder_rungs == rungs
            );
            for (number, hash) in &spec.params.required_block_hashes {
                assert_eq!(required.at(*number), Some(*hash));
            }
            // Every rung is required, between the highest pin and the checkpoint.
            let highest_pin = *spec.params.required_block_hashes.keys().next_back().unwrap();
            for (number, hash) in &spec.params.checkpoint_ladder {
                assert_eq!(required.at(*number), Some(*hash));
                assert!(*number > highest_pin && *number < checkpoint.0);
                assert_eq!(required.excludes(*number, B256::repeat_byte(0xee)), Some(*hash));
            }
            // Without the checkpoint, no rung is required either.
            let (required, state) = build(spec, true, &[]).unwrap();
            assert_eq!(required.len(), pins);
            assert_matches!(state, CheckpointState::Disabled(_));
        }
    }

    #[test]
    fn the_rungs_join_the_required_blocks_with_the_checkpoint() {
        let with = spec_with_ladder(&[(100, 1)], Some((500, 5)), &[(200, 2), (300, 3), (400, 4)]);
        let (required, state) = build(&with, false, &[pair(250, 9)]).unwrap();
        assert_eq!(
            required.as_slice(),
            [pair(100, 1), pair(200, 2), pair(250, 9), pair(300, 3), pair(400, 4), pair(500, 5)]
        );
        assert_eq!(
            state,
            CheckpointState::InForce {
                block: pair(500, 5),
                also_required_by_operator: false,
                ladder_rungs: 3
            }
        );
        // A header at a rung number with another hash is excluded, any other number is not.
        assert_eq!(required.excludes(300, hash(7)), Some(hash(3)));
        assert_eq!(required.excludes(300, hash(3)), None);
        assert_eq!(required.excludes(301, hash(7)), None);
        // A run of headers that holds another block at a rung is a conflict at that rung.
        let chain = run(190, 20, 0);
        let required = RequiredBlocks::new([pair(200, 2), pair(205, 3)]).unwrap();
        assert_eq!(required.conflicts_in(&chain).count(), 2);
        // The operator naming a rung with the same hash adds nothing.
        let (required, _) = build(&with, false, &[pair(200, 2)]).unwrap();
        assert_eq!(required.len(), 5);
    }

    #[test]
    fn a_rung_and_an_operator_pair_that_differ_conflict_like_the_checkpoint_does() {
        use RequiredSource::{Ladder, Operator, Pin};
        let with = spec_with_ladder(&[(100, 1)], Some((500, 5)), &[(200, 2), (300, 3)]);
        let err = build(&with, false, &[pair(300, 9)]).unwrap_err();
        assert_eq!(
            err,
            RequiredBlocksError::Conflict {
                number: 300,
                first: (Ladder, hash(3)),
                second: (Operator, hash(9))
            }
        );
        // The message names the rung's source and the way out, as the checkpoint's does.
        let message = err.to_string();
        assert!(message.contains("conflict at block 300"), "{message}");
        assert!(message.contains("the built-in checkpoint's ladder"), "{message}");
        assert!(message.contains("--required-block-hashes"), "{message}");
        assert!(message.contains("--etc.no-checkpoint"), "{message}");
        assert!(message.contains("RETC_NO_CHECKPOINT"), "{message}");
        // The way out works: with the checkpoint disabled the rungs are not there to conflict.
        let (required, state) = build(&with, true, &[pair(300, 9)]).unwrap();
        assert_eq!(required.as_slice(), [pair(100, 1), pair(300, 9)]);
        assert_eq!(state, CheckpointState::Disabled(pair(500, 5)));
        // A rung against a pin (a chain spec that contradicts itself) is refused too.
        let err = build(&spec_with_ladder(&[(200, 4)], Some((500, 5)), &[(200, 2)]), false, &[])
            .unwrap_err();
        assert_eq!(
            err,
            RequiredBlocksError::Conflict {
                number: 200,
                first: (Pin, hash(4)),
                second: (Ladder, hash(2))
            }
        );
    }

    #[test]
    fn a_ladder_without_a_checkpoint_is_not_required() {
        // The ladder is part of the checkpoint: a spec that has rungs but no checkpoint (a
        // custom genesis never has either) requires none of them.
        let (required, state) =
            build(&spec_with_ladder(&[(100, 1)], None, &[(200, 2)]), false, &[]).unwrap();
        assert_eq!(required.as_slice(), [pair(100, 1)]);
        assert_eq!(state, CheckpointState::Absent);
    }

    #[test]
    fn the_checkpoint_switch_reads_the_spellings_of_a_boolean_flag() {
        for on in ["1", "true", "TRUE", "yes", "on", "y", "t"] {
            assert!(is_no_checkpoint(on), "{on}");
        }
        for off in ["0", "false", "no", "off", "", "2", "enabled"] {
            assert!(!is_no_checkpoint(off), "{off}");
        }
    }

    #[test]
    fn the_chain_spec_alone_gives_its_pins_and_checkpoint_unless_the_environment_says_no() {
        // One of two tests that set `RETC_NO_CHECKPOINT` (the other is `EtcConsensus::new`'s in
        // `consensus.rs`); every test that reads it holds `TEST_ENV`.
        let _env = TEST_ENV.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let spec = spec_with_ladder(&[(100, 1)], Some((500, 5)), &[(300, 3)]);
        // SAFETY: serialised with the other readers of the variable in this crate's tests.
        unsafe { std::env::remove_var(NO_CHECKPOINT_ENV) };
        assert_eq!(
            RequiredBlocks::of_chain_spec(&spec).unwrap().as_slice(),
            [pair(100, 1), pair(300, 3), pair(500, 5)]
        );
        unsafe { std::env::set_var(NO_CHECKPOINT_ENV, "1") };
        let disabled = RequiredBlocks::of_chain_spec(&spec);
        unsafe { std::env::remove_var(NO_CHECKPOINT_ENV) };
        assert_eq!(disabled.unwrap().as_slice(), [pair(100, 1)]);
    }
}

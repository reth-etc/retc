# Upstream shims

Retc runs on unmodified Reth. Where Reth has no extension point for what a proof-of-work chain needs, Retc carries a shim; this document lists each one and the upstream change that would let Retc delete it.

Each section is drafted as a GitHub issue against `paradigmxyz/reth` (two are against `alloy-rs/evm2`, one against `alloy-rs/alloy`). All are generic extension points motivated by a proof-of-work, pre-merge-only chain, except item 17, a missing alias of an EIP's field name; none adds ETC-specific code to Reth, and none is a blocker, since every item has a working out-of-tree workaround. File paths and line numbers refer to the Reth release [v2.12.1](https://github.com/paradigmxyz/reth/tree/v2.12.1) (`749867fe`), the one Retc builds against, and, for evm2, to the version it uses (1.0.0).

---

## Where each change lands in Retc

None of these changes has been proposed yet, so Retc carries the code that stands in for them, isolated: each shim is a module that contains only what the upstream change would delete, carries an `UPSTREAM SHIM` header, at the start of its module doc or in its second paragraph (the item, the Reth capability that makes it unnecessary, and the removal steps), and is reached from the code that stays through the interface the upstream version would plausibly offer. Adopting a change is then "bump Reth, delete the module, change the call sites its header lists". Non-test lines count every line of the module before its test module (header and comments included); the figure in parentheses leaves out blank and comment lines.

| Item | Shim module | Non-test lines |
|------|-------------|----------------|
| 1. Backfill target policy | none: Retc relies on the tree's optimistic fallback | 0 |
| 2. Pluggable spec selection | `crates/etc-evm/src/shim/config.rs` | 154 (117) |
| 3. Block executor rules and reward hook | `crates/etc-evm/src/shim/executor.rs` | 212 (168) |
| 4. `Status` total difficulty | `crates/etc-network/src/shim/status_td.rs` | 292 (223) |
| 5. Ancestor-aware validation | `crates/etc-consensus/src/shim/ancestors.rs` (entangled with `EtcConsensus`, see below) | 70 (39) |
| 6. `daoForkSupport: false` | none: `EtcChainSpec` builds its fork list itself, which ETC needs anyway | 0 |
| 7. evm2 `BASEFEE` and blob opcode gates | `crates/etc-evm/src/shim/opcodes.rs` | 54 (33) |
| 8. Peer scoring presets | `crates/etc-network/src/shim/peers_config.rs` | 39 (19) |
| 8. Gas price over empty blocks | `crates/etc-node/src/gas_price.rs` | 197 (161) |
| 8. Pool validator hook and re-injection depth | `crates/etc-node/src/shim/pool_builder.rs` | 118 (90) |
| 8. Backfill task dropped by the shutdown | inline in `crates/etc-sync/src/backfill.rs` (`State::Stopped`, one arm of `EtcBackfillSync::poll`) | about 10 |
| 8. Health check without Paris | inline in `crates/etc-sync/src/driver.rs` (`KEEPALIVE`, `Driver::last_forkchoice`, one branch of `on_tick`) | about 8 |
| 8. Sync state at the peers' head | inline in `crates/etc-sync/src/driver.rs` (`Driver::caught_up`) and `driver/catch_up.rs` (`note_caught_up`) | about 15 |
| 9. e2e harness forkchoice retry | none in node code: a retry in `crates/etc-node/tests/e2e/pow.rs` (test code, not counted below) | 0 |
| 10. Unwind at `BackfillSyncBuilder::recover` | inline in `crates/etc-sync/src/backfill.rs` (`unwind_pipeline`) | about 20 |
| 11. Block errors in the bodies downloader | none: the block rules live in post-execution validation | 0 |
| 12. Sender recovery of downloaded blocks | none: the refusal below Homestead is a known limitation | 0 |
| 13. Latest valid hash with a proof-of-work parent | inline in `crates/etc-sync/src/driver/condemned.rs` (`Condemned`) | about 60 |
| 14. Keep validated bodies on a bad-block unwind | none: the backfill downloads them again | 0 |
| 15. Block source for the request handler | `crates/etc-network/src/shim/side_blocks.rs`, and `start_network` in `crates/etc-network/src/network.rs` (Reth's version fixes the handler) | 157 (123) for the module; `start_network` adds about 57, not counted below |
| 16. evm2 storage wipe on creation | none: the ECES fixtures it affects, blockchain and state tests, are expected failures in `crates/eces-tests/src/known.rs` (`KnownFailure`, test code) | 0 |
| 17. alloy `mixhash` alias | inline in `crates/etc-chainspec/src/genesis_format.rs` (`read_mixhash`) and `read_genesis` with its call in `parser.rs` | about 20 |
| not listed: structured invalid-payload answer | `crates/etc-consensus/src/shim/engine_error.rs` | 51 (33) |
| **Total, modules** | | **1344 (1006)** |
| not listed: generic `run_case` in `ef-tests` | `crates/eces-tests/src/shim/run_case.rs` (test code, not shipped in the binary, not counted in the total) | 455 (370) |

Item 9 is test-only: the retry is about 25 lines of test code (`a_far_chain_survives_a_restart_between_chunks`), not counted in the total.

Items without a shim above have no code in Retc, and what is not a shim is ETC logic that no upstream change would remove: the PoW block import, the driver, the chunked backfill, the required blocks, the chain spec, the consensus rules, the block assembler that keeps ommers (`crates/etc-evm/src/assembler.rs`: ETC blocks carry the uncles their execution rewarded, which Reth's Ethereum assembler never writes) and the total-difficulty table (`crates/etc-engine/src/td_table.rs`: Reth removed total difficulty on purpose after the merge and will not bring it back, so the table and its indexer are Retc's own code).

---

## 1. Make the backfill target policy a `TreeConfig` option

**Status.** Conditional. With a zero finalized hash the Ethereum kind already falls back to an optimistic backfill towards the head (`backfill_sync_target`, `crates/engine/tree/src/tree/sync.rs:424-437`) and re-evaluates it on every later forkchoice update whose head is beyond the threshold (`on_disconnected_downloaded_block`, `sync.rs:455-457`). Retc's driver re-sends the FCU every 5 s while the tree answers `SYNCING` and names the next chunk's tip once the target is canonical, which completes the sync; the e2e test `a_far_chain_is_synced_one_chunk_per_backfill` syncs a 3,400-block chain through the pipeline that way. The issue is worth filing only if the fallback stops completing a sync. Retc will not work around it with a finalized hash, since nothing is final on a proof-of-work chain.

**Problem.** `EngineApiTreeHandler` chooses the backfill target by `EngineApiKind`: `finalized_block_hash` for `Ethereum`, `head` for `OpStack` (`backfill_target_hash`, `crates/engine/tree/src/tree/sync.rs:372-378`). After a backfill with a zero finalized hash the Ethereum kind does not re-run the distance check on its own (`on_backfill_sync_finished`, `sync.rs:181`); it waits for the next FCU. The kind is derived from `chain_spec.is_optimism()` in the launcher (`crates/node/builder/src/launch/engine.rs:286-290`). A chain with no consensus layer has no finalized hash to offer, and presenting an arbitrary ancestor as finalized makes it permanent (`on_canonicalized_sync_target`, `tree/canonical.rs:318`), which a proof-of-work chain cannot claim.

**Proposed API.**

```rust
pub enum BackfillTarget { Finalized, Head }
impl TreeConfig {
    pub const fn with_backfill_target(self, target: BackfillTarget) -> Self;
}
```

`backfill_target_hash` and the post-backfill re-check (`on_backfill_sync_finished`) read the option instead of `engine_kind.is_opstack()`; the launcher sets `Head` for OpStack to keep current behaviour. `EngineOrchestratorBuilder::engine_kind` is already public (`crates/engine/tree/src/launch.rs:72`), so alternatively the kind could be supplied by the node types.

**Affected files.** `crates/engine/primitives/src/config.rs`, `crates/engine/tree/src/tree/sync.rs` (`backfill_target_hash`, `on_backfill_sync_finished`), `crates/node/builder/src/launch/engine.rs`, `crates/node/core/src/args/engine.rs` (CLI flag).

**Alternatives considered.** Overriding `EthChainSpec::is_optimism` (side effects on discv5 `NetworkStackId`, `StaticFileProvider` and `launch/common.rs`); a custom `LaunchNode` (duplicates ~500 lines of `engine.rs`); re-sending FCUs with a zero finalized hash until the tip is reached (what Retc does; it relies on the optimistic fallback, which is not a documented contract).

**In Retc today.** No shim: nothing is implemented for this item, and the driver relies on the optimistic fallback described above.

---

## 2. Pluggable spec selection in `EthEvmConfig`

**Problem.** `EthEvmConfig` maps hardforks to `SpecId` with a hardcoded `EthereumHardforks` ladder (`crates/ethereum/evm/src/convert.rs:20-58`), used by `evm_env`, `next_evm_env` and `evm_env_for_payload` (`crates/ethereum/evm/src/lib.rs:412-453, 540`). `EvmFactory::spec_id` and `EvmFactory::version` receive only the base `SpecId` (`crates/ethereum/evm/src/factory.rs:51-63`), never the header, so a chain whose fork is a *subset* of an Ethereum fork (ETC's Die Hard = Spurious Dragon without EIP-161/170, Mystique = London without EIP-1559/3198, Spiral = Shanghai without EIP-4399/4895, all block-activated) must copy the ~150-line `ConfigureEvm` implementation to change the ladder.

**Proposed API.** A new `EvmFactory` method with a default implementation, so no existing implementor changes:

```rust
pub trait EvmFactory {
    /// Like `version`, with the block the EVM is configured for. The default ignores the block.
    fn version_for_block(&self, spec: Self::SpecId, chain_id: u64, block_number: u64, timestamp: u64) -> Version {
        self.version(spec, chain_id)
    }
}
```

`EthEvmConfig::evm_env_from_base_spec` and its callers pass the header's number and timestamp. A factory can then derive runtime `EvmFeatures` edits per block without touching `ConfigureEvm`.

**Affected files.** `crates/ethereum/evm/src/factory.rs`, `crates/ethereum/evm/src/lib.rs` (`evm_env_from_base_spec` call sites), `crates/ethereum/evm/src/convert.rs`.

**Alternatives considered.** Changing the signature of `version` (breaks every implementor); a boxed `Fn(&C, &Header) -> SpecId + Send + Sync + 'static` selector on `EthEvmConfig` (a `'static` closure in a config type, which Reth avoids); expressing the partial forks as `EthereumHardfork` aliases (works for Die Hard, whose superset Spurious Dragon is block-keyed and read by nothing but the ladder and the RPC chain config; wrong for Mystique and Spiral: London drags a base fee into every header, Shanghai is timestamp-keyed so a `Block` condition is never active); a full custom `ConfigureEvm` (what `etc_evm::EtcEvmConfig` does today: about 150 lines, most of them `EthEvmConfig`'s environment and context construction copied).

**In Retc today.** `crates/etc-evm/src/shim/config.rs` is `EtcEvmConfig`, whole: its header lists what copies `EthEvmConfig` (the `ConfigureEvm` impl, the two context builders verbatim, `block_env`, `evm_env_at`). What stays is `spec.rs` (`etc_spec_at_block`, `etc_version`). To remove: delete the module; `EtcEvmConfig` becomes `EthEvmConfig<EtcChainSpec, EtcEvmFactory>`, with `evm_env_at`'s selection moved into the factory's per-block version hook. Two more things the module carries must move out first: `type BlockAssembler = crate::EtcBlockAssembler` (`EthEvmConfig` fixes `EthBlockAssembler`, which writes empty ommers, so the assembler would need to be pluggable too) and the next-block difficulty in `next_evm_env` (`EthEvmConfig` leaves it zero, so a hook that fills it from `etc_chainspec::difficulty` is needed); `etc_node::EtcComponentsBuilder` and the `ConfigureEngineEvm<EtcExecutionData>` impl in `etc-engine/src/payload.rs` name the new type. As drafted, the hook edits the version only, so the base `SpecId` for Mystique and Spiral would still need a way out of the hardcoded ladder.

---

## 3. `EthBlockExecutor::new_with_rules` and a post-block reward hook

**Problem.** `reth_evm_ethereum::EthBlockExecutor::new` always builds `EthBlockRules::new(chain_spec, number, deposit)` (`crates/ethereum/evm/src/executor.rs:82-104`), whose `base_block_reward` is the Ethereum mainnet 5/3/2 ETH ladder with uncle formula, and `EthBlockExecutorFactory::create_executor` is fixed to it (`crates/ethereum/evm/src/factory.rs: 351-360`). A chain with a different pre-merge reward schedule (ETC's ECIP-1017 eras) must wrap the executor, call evm2's `start_block` to replace the rules, and re-implement balance increments through `commit_pending_state`. Reward traces in RPC (`crates/rpc/rpc/src/trace.rs:334-375`, `otterscan.rs:83`) use evm2's Ethereum ladder (`block_reward`, `ommer_reward`, evm2 `block/ethereum/execution.rs:614-640`), not the executor's rules.

**Proposed API.** Three separate PRs, each useful on its own:

```rust
// PR 1: let a wrapper supply the rules without re-implementing the executor.
impl<'a, Evm, Spec, R> EthBlockExecutor<'a, Evm, Spec, R> {
    pub fn new_with_rules(evm: Evm, ctx: EthBlockExecutionCtx<'a>, rules: EthBlockRules, receipt_builder: R) -> Self;
}

// PR 2: a reward schedule the executor factory consults instead of the hardcoded ladder.
/// Rewards credited after a block is executed. At most two ommers exist, so no allocation.
pub struct BlockRewards {
    pub miner: U256,
    pub ommers: [Option<U256>; 2],
}
pub trait BlockRewardSchedule<H: BlockHeader>: Send + Sync {
    /// Returns the rewards of `header`, or `None` after the merge.
    fn rewards(&self, header: &H, ommers: &[H]) -> Option<BlockRewards>;
}
impl<R, C, F> EthBlockExecutorFactory<R, C, F> {
    pub fn with_reward_schedule(self, schedule: Arc<dyn BlockRewardSchedule<Header>>) -> Self;
}

// PR 3: `trace_block` and otterscan reward traces read the same schedule (and evm2 lets them).
```

**Affected files.** `crates/ethereum/evm/src/{executor.rs,factory.rs,lib.rs}`, `crates/rpc/rpc/src/{trace.rs,otterscan.rs}`. In evm2: make `apply_balance_increments` public or accept a reward callback in `EthBlockRules`, and for PR 3 a reward schedule the trace helpers of `block/ethereum/execution.rs` can take.

**Alternatives considered.** Setting `base_block_reward: None` through `start_block` and crediting rewards in a wrapper's `finish` (what `etc_evm::EtcBlockExecutor` does today: about 210 lines, most of them forwarding the `BlockExecutor` methods, relying on evm2 internals Reth does not re-export).

**In Retc today.** `crates/etc-evm/src/shim/executor.rs` is only the forwarding: `EtcBlockExecutor` (its fifteen `BlockExecutor` methods and the `start_block` with reward-free rules) and `EtcBlockExecutorFactory`. The ETC part is `crates/etc-evm/src/reward_hook.rs` (`apply_rewards`, `reward_era_at`, with the tests that run through `EtcEvmConfig`) and `rewards.rs`. To remove: delete the module; `EtcEvmConfig` holds Reth's `EthBlockExecutorFactory< RethReceiptBuilder, EtcChainSpec, EtcEvmFactory>` built with `EthBlockRules::default()` and `apply_rewards` as the hook. RPC reward traces (PR 3) have no shim: they use evm2's Ethereum ladder today (a known limitation).

---

## 4. Source the `Status` total difficulty from a hook when Paris is absent

**Problem.** `EngineNodeLauncher` calls `network_handle.update_status(Head { total_difficulty: final_paris_total_difficulty().filter(is_paris_active).unwrap_or_default(), .. })` on every canonical block (`crates/node/builder/src/launch/engine.rs:414-422`), and `lookup_head` seeds the initial `Head` with TD zero (`crates/node/core/src/node_config.rs:442-446`). On a proof-of-work network peers select sync sources by the TD in `Status`; a node advertising 0 is never chosen. The call goes through `NetworkSyncUpdater::update_status` on the generic `Network` component, so a downstream `FullNetwork` wrapper can rewrite the TD, but it must delegate every method of `FullNetwork` and its supertraits: 40 methods and two associated types across eight traits, including the provided `Peers` methods that `NetworkHandle` overrides (`etc_network::EtcNetwork`).

**Proposed API.**

```rust
/// Source of the total difficulty the launcher puts into `Head` for `Status` updates.
pub trait HeadTotalDifficulty: Send + Sync {
    /// Returns the total difficulty of `header`, or `None` to use the Paris-based default.
    fn head_total_difficulty(&self, header: &SealedHeader) -> Option<U256>;
}
```

`FullNodeComponents` gains an accessor with a default implementation returning a no-op source; `EngineNodeLauncher` and `NodeConfig::lookup_head` consult it before falling back to `final_paris_total_difficulty().filter(is_paris_active)`.

**Affected files.** `crates/node/builder/src/launch/engine.rs`, `crates/node/core/src/node_config.rs`, `crates/node/api/src/node.rs`.

**Alternatives considered.** The `FullNetwork` wrapper (what Retc does); skipping the launcher's whole `update_status` (wrong: it also refreshes `forkid`, `blockhash` and `latest_block`); skipping only the TD field (not possible: `update_status` receives a complete `Head`). `NetworkConfigBuilder::eth_rlpx_handshake` (`crates/net/network/src/config.rs:612`) could put the right TD into the `Status` message, but it is no replacement for the wrapper: the wrapper is still needed for `fetch_client` (`ExcuseEmpty`, below), and a handshake sees only the status of the moment, so it cannot hold back a head whose total difficulty is not known yet as `update_status` does.

**In Retc today.** `crates/etc-network/src/shim/status_td.rs` is `EtcNetwork<Net, P>`: `inner` and the `TdStore`, the six forwarding impls, the `update_status` rewrite and `fetch_client` (see below), which drops an update whose head has no known total difficulty (neither stored nor computable from its parent's) instead of forwarding it with zero; the indexer reports that head once it has stored the value. A hook that replaces the shim must be able to say the same, or a peer that connects in between sees the new hash with total difficulty zero. The consensus, the announcement channel and the block import's outcome queue the driver needs are `PowNetwork` (`etc-network/src/network.rs`), left by `build_network` (called by `EtcComponentsBuilder` of `etc-node`) in the `PowNetworks` slot of the `EtcNode`; `request_headers` is a function of Reth's `NetworkHandle`, and `announce_block` is the handle's own. The module is also the only place that installs `ExcuseEmpty` (`etc-network/src/excuse_empty.rs`): `fetch_client` wraps the handle's client, which is the engine's; the driver takes the inner handle's client and is not excused. Deleting the module therefore removes the excuse for empty bodies answers from the engine's downloads too, so install `ExcuseEmpty` somewhere else first (Reth has no hook for the engine's client) or drop it and accept the penalties. To remove: delete the module; `build_network` returns `handle` (dropping the `.set_head(..)` seed) and the network type of `EtcComponentsBuilder` becomes `NetworkHandle<EtcNetworkPrimitives<Pool>>`; replace `.handle()` with the value itself in `etc_sync::driver::spawn_with` and in the e2e test; `Network = EtcNetwork<..>` becomes `Network = NetworkHandle<..>` in the bounds of `etc_sync::driver::spawn_with` and `DriverStart::hook` (`etc-node/src/launch.rs`).

---

## 5. Ancestor-aware block validation and batched header validation

**Problem.** `FullConsensus::validate_block_post_execution` receives only the block and its execution result (`crates/consensus/consensus/src/lib.rs:74-93`), and `HeaderValidator::validate_header_against_parent` only header and parent (`crates/consensus/consensus/src/lib.rs:95-165`). Uncle rules need up to seven ancestors and their uncle lists. A downstream consensus can hold a provider, but `BlockchainProvider` sees only the canonical chain (`crates/storage/provider/src/providers/consistent.rs:392-436`), not the engine's in-memory side chains, and the engine validates blocks whose parent is still unknown (`crates/engine/tree/src/tree/insert.rs:272-285, 333-340`). `find_block_by_hash` with `BlockSource::Any` (`consistent.rs:746-776`) also returns a side block the tree holds in memory, but nothing hands the consensus a provider at validation time.

`HeaderValidator::validate_header_range` already exists with a sequential default (`crates/consensus/consensus/src/lib.rs:174-192`) and the engine's range downloads call it (`crates/net/p2p/src/full_block.rs:867`), but the staged pipeline's reverse header downloader validates one header at a time (`crates/net/downloaders/src/headers/reverse_headers.rs:253-329`), so proof-of-work seal verification cannot be parallelised across a response during backfill.

The engine path needs nothing upstream: `EtcConsensus` overrides `validate_header_range` to check the seal-free rules, then the parent links, then the seals, so a peer's forged lower headers never cost a seal check or an epoch cache.

**Proposed API.**

```rust
pub trait FullConsensus<N: NodePrimitives> {
    /// Like `validate_block_post_execution`, with a lookup that sees in-memory and persisted
    /// ancestors: the header and the ommer hashes of the block with that hash, or `None` when
    /// it is unknown to the node.
    fn validate_block_post_execution_with_ancestors(
        &self,
        block: &RecoveredBlock<N::Block>,
        result: &BlockExecutionResult<N::Receipt>,
        ancestors: &dyn Fn(&B256) -> Option<(SealedHeader<N::BlockHeader>, Vec<B256>)>,
    ) -> Result<(), ConsensusError> { self.validate_block_post_execution(block, result, None, None) }
}
```

`ReverseHeadersDownloader::process_next_headers` calls `validate_header_range` on each response instead of validating header by header; the engine and the Execution stage pass a closure over `tree_state` plus provider. Post-execution, not pre-execution: the bodies downloader calls pre-execution validation and retries any error there for ever (item 11). An ancestor the lookup does not know must map to a transient error (`Consensus::is_transient_error`), because the tree validates blocks whose parent is still unknown (`crates/engine/tree/src/tree/insert.rs:272-285, 333-340`).

**Affected files.** `crates/consensus/consensus/src/lib.rs`, `crates/net/downloaders/src/ headers/reverse_headers.rs`, `crates/engine/tree/src/tree/{insert.rs,payload_validator.rs}`, `crates/stages/stages/src/stages/execution/mod.rs`.

**Alternatives considered.** A header/uncle cache inside the downstream consensus filled from the validation calls it receives, with missing-ancestor errors flagged transient (what Retc does); moving the duplicate-uncle check to post-execution during backfill.

**In Retc today.** `crates/etc-consensus/src/shim/ancestors.rs` holds `RecentBlocks` (the cache of validated blocks, an LRU), `AncestorLookup` and the capacity. They are entangled with `EtcConsensus`, which this does not untangle: the fields `recent` and `ancestors`, `set_ancestor_lookup`, `ancestor`, the `recent` insert at the end of `validate_block_post_execution` and `EtcConsensusError::UncleAncestorsUnavailable` with its transient arm. To remove: delete the module and those uses, take the ancestors from what Reth passes, and delete `canonical_ancestor` and `install_ancestor_lookup` (`etc-node/src/lib.rs`, the one place that calls `set_ancestor_lookup` outside tests, used by `EtcComponentsBuilder::build_components` and `import_checked`). The batched header validation half has no shim.

---

## 6. Honour `daoForkSupport: false` in `ChainSpec::from(Genesis)`

**Problem.** `From<Genesis>` activates `EthereumHardfork::Dao` whenever `daoForkBlock` is set and ignores `daoForkSupport` (`crates/chainspec/src/spec.rs:815`; the test at `spec.rs:2906` even asserts this). `daoForkSupport: false` means the node follows the non-DAO chain. An Ethereum Classic genesis with `daoForkBlock: 1920000, daoForkSupport: false` makes Reth apply the DAO irregular state change and diverge at block 1,920,000.

**Proposed API.** Insert `Dao` only when `dao_fork_support` is true; keep `create_chain_config`'s round trip (`spec.rs:284-290`) consistent. This changes the EIP-2124 fork id of a genesis file that sets `daoForkBlock` with `daoForkSupport: false`, which is the point, and the test around `spec.rs:2906` that asserts today's behaviour must be updated.

**Affected files.** `crates/chainspec/src/spec.rs`.

**Alternatives considered.** Building the hardfork list downstream and ignoring the genesis config keys, which is what Retc does; the fix is then a bug report on behalf of any Ethereum Classic genesis fed to stock Reth.

**In Retc today.** No shim: `EtcChainSpec` builds its fork list itself, which ETC needs anyway (Die Hard, Mystique and Spiral are not Ethereum forks); the parser ignores `daoForkSupport` the same way. Nothing would be deleted.

---

## 7. evm2: gate `BASEFEE` and the blob opcodes behind features or allow removing an opcode

**Problem.** (Against `alloy-rs/evm2`.) Opcode tables are compile-time per base `SpecId`: `LONDON` adds `BASEFEE`, `SHANGHAI` adds `PUSH0` and `CANCUN` adds `BLOBHASH` and `BLOBBASEFEE` with `TLOAD`, `TSTORE` and `MCOPY` (`crates/evm2/src/version/mod.rs:749-803`). A Shanghai-subset fork without EIP-3198 (ETC Spiral) must build a custom `EvmConfig` overlay over the `SHANGHAI` table and replace 0x48 with `instructions::invalid`, and a Prague-subset fork without EIP-3198, EIP-4844 and EIP-7516 (ETC Wasp) the same over the `PRAGUE` table for 0x48, 0x49 and 0x4a. That works with public API (`OpcodeConfig::base`, `set_instruction`, `ExecutionConfig::for_config`) but leaves `is_defined` true for those opcodes and forces the JIT to treat the tables as custom.

**Proposed API.** `EvmFeatures::EIP3198`, `EIP4844` and `EIP7516` checked by the `BASEFEE`, `BLOBHASH` and `BLOBBASEFEE` instructions (consistent with `EIP4399` gating `DIFFICULTY`, `crates/evm2/src/interpreter/instructions/block.rs:38-45`), or a public `OpcodeConfig::unset(opcode)`.

**Affected files.** `crates/evm2/src/version/{features.rs,mod.rs,opcode_config.rs}`, `crates/evm2/src/interpreter/instructions/block.rs`.

**In Retc today.** `crates/etc-evm/src/shim/opcodes.rs` holds the Spiral and Wasp opcode overlays (`SpiralEvmConfig`, `WaspEvmConfig`) and their `spiral_execution_config` and `wasp_execution_config`. `EtcEvmFactory::execution_config` in `factory.rs`, which stays with the transaction registry and the precompiles, has one branch that calls each. To remove: delete the module and those branches (with them the whole override), add `EvmFeatures::EIP3198` to `SPIRAL.remove` and the three features to `WASP.remove` in `spec.rs` (or call `unset` there), and update `spiral_table_has_no_basefee` and `wasp_table_has_no_basefee_or_blob_opcodes`.

---

## 8. Smaller items

* **Skip `ConsensusLayerHealthEvents` when no Paris fork is configured.** The stream warns "Post-merge network, but never seen beacon client" unless `--debug.tip` or dev mode is set (`crates/node/builder/src/launch/common.rs:1275-1289`). Return the empty stream as well when `chain_spec.final_paris_total_difficulty().is_none()`. Downstream workaround: Retc's driver restates the canonical head with a forkchoice update every 60 s, inside the 120 s the check tolerates (`crates/node/events/src/cl.rs:18`).
* **A sync state that follows the consensus side.** The launcher marks the network as syncing on every start (`crates/node/builder/src/launch/engine.rs:191-192`) and only a canonical block or `--debug.startup-sync-state-idle` clears it, so a node at its peers' head takes no transaction gossip until the next block (`crates/net/network/src/transactions/mod.rs:722, 1430`). Let the node's consensus side report "caught up" through `NetworkSyncUpdater`, or keep the initial state until it does. Downstream, Retc's driver sets `SyncState::Idle` once a peer is connected, none claims more work than the head and no backfill run is active.
* **`NetApi` network id distinct from chain id.** `net_version` returns `chain_id` (`crates/rpc/rpc/src/net.rs:33-35`); accept an optional network id in `NetApi::new`, and in `NetworkConfigBuilder::network_id` users (`crates/net/network/src/config.rs:651`). Downstream, `etc_node::net_version_module` answers the network id (1 for classic, 7 for mordor) and replaces Reth's method on every transport that serves `net`, through `RpcAddOns::extend_rpc_modules` (`add_or_replace_if_module_configured`); `eth_chainId`, `net_listening` and `net_peerCount` stay Reth's.
* **A configurable name for the data root and the configuration file.** The data root is `<data dir>/reth` (`crates/node/core/src/dirs.rs:20-22`) and the configuration file is `reth.toml` (`dirs.rs:359-361`), both fixed, and every command except `node` keeps its `EnvironmentArgs` private, so a downstream binary cannot rename either consistently. Read both names from a process-global default, as `DefaultLogArgs` does for the log file name. Downstream, Retc keeps Reth's names: `reth/<chain id>/` and `reth.toml`.
* **Public insertion of an executed block.** `EngineApiRequest::InsertExecutedBlock` is reachable only from the launcher's built-payload stream (`crates/node/builder/src/launch/engine.rs:435-439`). Exposing it on `ConsensusEngineHandle` lets a miner insert a sealed block without routing it through `PayloadBuilderService` events.
* **Pruning side chains without a finalized block.** The in-memory state prunes non-canonical blocks only below the finalized block (`on_blocks_persisted` and `prune_conflicting_with_finalized`, `crates/chain-state/src/in_memory/canonical.rs:221-247` and `in_memory/blocks.rs`, driven from `crates/engine/tree/src/tree/persist.rs:385-407`), so a node that never finalizes (proof of work) keeps every executed side block in memory until a backfill run. A `TreeConfig` depth after which side chains are dropped from memory, without making anything irreversible, would bound that. Not urgent: the cost is the uncle rate of the network in executed blocks.
* **A linear `on_new_head`.** When the tree switches to a heavier fork, `on_new_head` rebuilds every already persisted old-chain block through `canonical_block_by_hash` (`crates/engine/tree/src/tree/canonical.rs:350`), and each rebuild recomputes the block's trie changeset by rewinding the trie from the database tip, one state root per block (`crates/storage/storage-overlay/src/changeset_cache.rs`, `crates/trie/db/src/changesets.rs`). A reorg across p persisted blocks costs about p²/2 state roots on the engine thread. Computing the changesets of the whole range in one pass would make it linear. Downstream, Retc keeps the newest 128 canonical blocks in memory so reorgs inside that window avoid it ([architecture README](architecture/README.md#known-limitations)).
* **No terminate-time save during a backfill run.** On `FromOrchestrator::Terminate` the tree calls `persist_until_complete` (`PersistTarget::Head`) without looking at `backfill_sync_state` (`crates/engine/tree/src/tree/mod.rs:675-682`), while the `PersistTarget::Threshold` path returns early unless the backfill is idle (`tree/persist.rs:291-297`). A run that wrote above Finish makes that save fail and log "Persistence service failed" and "Termination failed": after a fork's unwind at the frontier check (`crates/storage/provider/src/providers/database/provider.rs:551-562`), after a forward run's headers at the static-file header append (`UnexpectedStaticFileBlockNumber`, `static_file/writer.rs:909-910`), with the other segments written in parallel and left uncommitted (`static_file/manager.rs:659`). Ask: skip `persist_until_complete` in `Terminate` when the backfill is not idle, as the threshold path does; the run's checkpoints are what the restart resumes from. Downstream: nothing, the restart recovers ([architecture README](architecture/README.md#known-limitations)).
* **A backfill task dropped by the shutdown is not a fatal error.** The shutdown signal drops the backfill task (`spawn_critical_blocking_task`), whose closed channel `PipelineSync` reports as `BackfillEvent::TaskDropped` (`crates/engine/tree/src/backfill.rs`), and the orchestrator turns that into `ChainEvent::FatalError` (`crates/engine/tree/src/chain.rs:105-108`). The launcher's loop selects between that event and the same shutdown signal (`crates/node/builder/src/launch/engine.rs:387-461`): when the fatal error wins, the loop ends without `Terminate`, nothing is saved, and the engine thread never exits (the tree owns a sender of its own channel), so it keeps the database open. Ask: handle the shutdown first (a biased select), or send `Terminate` on every exit of the loop. Downstream, `EtcBackfillSync::poll` stays pending when the task was dropped after the shutdown signal fired.
* **Do not log an ERROR when execution aborted because the block is invalid.** The receipt root task logs "Receipt root task received incomplete receipts, execution likely aborted" at ERROR when it got fewer receipts than expected (`crates/engine/tree/src/tree/payload_processor/receipt_root_task.rs:111-116`), which is what an invalid block does (seen for a transaction with a high-s signature), and the engine then rejects the block with a WARN. Ask: log at debug when execution failed with a block error. Downstream: nothing ([architecture README](architecture/README.md#known-limitations)).
* **Remove and save in one commit on a disk reorg.** When the persisted chain is not an ancestor of the canonical head, `advance_persistence` sends `RemoveBlocksAbove` (`crates/engine/tree/src/tree/persist.rs`, `find_disk_reorg`), and `on_remove_blocks_above` commits the removal alone (`crates/engine/tree/src/persistence.rs:152`); the new chain is saved by a later `SaveBlocks`, only up to `head − memory_block_buffer_target`. A crash in between restarts the node on the fork point. Ask: remove and save in one provider transaction, or save the new chain before removing the old one. Downstream: nothing ([architecture README](architecture/README.md#known-limitations)).
* **Re-exports** in `reth-evm-ethereum` of the evm2 items a custom executor needs (`EthBlockRules`, `EthBlockExecutor::{start_block, commit_pending_state, apply_post_execution_changes}`, `PendingState`), so downstream crates can drop their direct evm2 dependency and its version moves with Reth's. Reth makes no semver promise for evm2 internals and none is asked for here.
* **A validator hook in `EthereumPoolBuilder`.** `EthereumPoolBuilder::build_pool` builds the validator, the blob store and the KZG warm-up in one body (`crates/ethereum/node/src/node.rs: 638-742`, `build_pool` at 678-741), and its only knob is `init_kzg_settings`, so a node that must change the validator (Retc: no types 2, 3 and 4, type 1 only from Berlin) copies the body. Ask: a modifier over the `EthTransactionValidatorBuilder` and over the built `EthTransactionValidator` (for `set_additional_stateless_validation`), applied before `TransactionValidationTaskExecutor` spawns it.
* **A re-injection depth in the pool's maintenance.** `maintain_transaction_pool` re-injects the transactions of a reorg's old chain at any depth (`crates/transaction-pool/src/maintain.rs:340-455`); `max_update_depth` (64) bounds commits only. Ask: a `MaintainPoolConfig` depth past which a reorg re-injects nothing, measured between the two heads. Downstream, the pool builder spawns Reth's maintenance itself, its canonical stream mapped by `pool::bound_reinjection` (a reorg whose heads are more than 64 blocks apart becomes a commit), and copies the local-transactions backup task, private in `crates/node/builder/src/components/pool.rs`.
* **Filters that follow a reorg.** A block or log filter remembers the head number of its last poll (`crates/rpc/rpc/src/eth/filter.rs:271`), so after a reorg it skips the new chain's blocks at or below it. Ask: remember the delivered hashes and deliver from the newest one still canonical. Downstream, `etc_node::filter_module` replaces the block and log filter methods.
* **Side blocks by hash and `eth_syncing` after a backfill.** RPC reads blocks through the provider, which sees the canonical chain only, so a side block the engine tree holds answers `null`; and the network's sync flag, which `eth_syncing` reads, is lowered only by a block followed live (`crates/node/builder/src/launch/engine.rs:412`), not when a backfill ends. Downstream, `block_by_hash_module` serves the engine's last executed blocks and `syncing_module` reads the driver's view.
* **A gas price oracle that does not read an empty block as zero demand.** `GasPriceOracle::suggest_tip_cap` pushes a zero sample for every block without samples (`crates/rpc/rpc-eth-types/src/gas_oracle.rs:190-192`), which suits a chain with a base fee. On a chain where blocks are often empty (a proof-of-work chain with few transactions) the percentile falls to zero, a price a pool with a minimum gas price rejects. Ask: an option to skip empty blocks, or to carry the last suggestion over them. Downstream, `etc_node::gas_price_module_with` replaces `eth_gasPrice` and `eth_maxPriorityFeePerGas` with an oracle that counts such a block as the previous suggestion.
* **Peer scoring presets.** `PeersConfig::default()` bans a peer after 13 request timeouts or 13 closed sessions for 12 hours (`crates/net/network-types/src/peers/reputation.rs`, `config.rs`), which suits a large network of replaceable peers. On a network with a handful of peers a header download that sends every request to its only peer bans it in minutes. Retc overrides the weights after `build_network_config` (`pow_peers_config`): timeout 0, dropped -1024, ban 15 minutes. A `PeersConfig` preset or a `NetworkArgs` option for small networks would remove the need to tell a configured value from the default.

**In Retc today.**

* Health check without Paris: an inline shim in `crates/etc-sync/src/driver.rs` (`KEEPALIVE`, `Driver::last_forkchoice`, a branch of `Driver::on_tick`); the doc comment of `KEEPALIVE` has the removal steps.
* Pool validator hook: `crates/etc-node/src/shim/pool_builder.rs` (`EtcPoolBuilder`), a copy of `EthereumPoolBuilder::build_pool` minus the blob and KZG parts, with the maintenance tasks spawned in it. The ETC policy stays in `crates/etc-node/src/pool.rs` (`etc_validator`). To remove: delete the module and its re-export in `lib.rs`, add `reth-node-ethereum` back as a dependency, and use `EthereumPoolBuilder::default().<modifier>(..)` where `EtcPoolBuilder` is named (the `EtcPool` alias and `EtcComponentsBuilder::build_components`), with a modifier that calls `pool::etc_validator(builder, blob_store, price, floor)` and captures the miner's price cell (`MinerGasPrice`) and the pool's minimal fee, which the modifier moves to the validator. On every Reth bump, until then: diff `build_pool` against the copy, and re-check the `EthTransactionValidatorBuilder` switches, the signature of `set_additional_stateless_validation` and `TxPoolBuilder`.
* Sync state at the peers' head: `Driver::caught_up`, set by `spawn_with` to a closure that sets `SyncState::Idle` while Reth reports the node initially syncing, and `Driver::note_caught_up`, which `catch_up` calls. To remove: delete both and the closure.
* Gas price oracle: `crates/etc-node/src/gas_price.rs` (`Oracle`, `gas_price_module_with`, `oracle_default`). To remove: delete the module, its re-export in `lib.rs` and the `add_or_replace_if_module_configured` call for it in the `extend_rpc_modules` closure of `lib.rs`.
* Peer scoring presets: `crates/etc-network/src/shim/peers_config.rs` (`pow_peers_config`). To remove: delete the module and the call in `etc_network::build_network`.
* Backfill task dropped by the shutdown: `State::Stopped` and the `Err` arm that sets it in `EtcBackfillSync::poll` (`crates/etc-sync/src/backfill.rs`). To remove: delete both, and the test `a_run_dropped_by_the_shutdown_is_not_reported_to_the_engine`.
* The other bullets have no shim module. Three name the code that answers them in place (`net_version_module`, `filter_module`, and `syncing_module` with `block_by_hash_module`, in `crates/etc-node/src/rpc.rs` and `filter.rs`); the rest have no code in Retc.

---

## 9. e2e harness: retry the restated forkchoice update while the engine answers SYNCING

**Problem.** `E2ETestSetupBuilder`'s restart path (`StoppedNode::start`, `relaunch_node`) calls `restate_forkchoice` (`crates/e2e-test-utils/src/setup_builder.rs`), which sends one forkchoice update right after the node launches and fails unless the answer is VALID (`the restarted node loaded from disk is not valid: SYNCING`). On a restart after any pipeline run, Reth's launch-time pipeline-consistency check (`check_pipeline_consistency`) compares the checkpoints of every stage it knows with the ones the pipeline contains. A node that does not prune senders has `PruneSenderRecovery` at checkpoint 0, a stage the pipeline does not contain, so the check decides the node is inconsistent and the engine starts an initial backfill. That backfill does no work and lasts microseconds, but a forkchoice update that lands inside it gets SYNCING. The node is correct: a consensus client retries the update, and Retc's driver does so on its next tick. Only the harness, which sends the update once, fails, intermittently (more often under CPU load).

**Proposed change.** Poll while `payload_status.is_syncing()` in `restate_forkchoice`, as a consensus client does. Optionally, make `check_pipeline_consistency` skip the stages that are not in the pipeline, so the no-op backfill is not started at all. The first part, as a diff against Reth `main`:

```diff
--- a/crates/e2e-test-utils/src/setup_builder.rs
+++ b/crates/e2e-test-utils/src/setup_builder.rs
@@ -778,8 +778,16 @@
         safe_block_hash: hash(BlockNumberOrTag::Safe)?.unwrap_or_default(),
         finalized_block_hash: hash(BlockNumberOrTag::Finalized)?.unwrap_or_default(),
     };
-    let updated =
-        node.inner.add_ons_handle.beacon_engine_handle.fork_choice_updated(state, None).await?;
+    // A node whose stage checkpoints are not all equal (e.g. after any pipeline run on a node that
+    // does not prune senders, whose `PruneSenderRecovery` checkpoint stays at 0) starts a backfill
+    // at launch, and the engine answers SYNCING until it finishes: retry, as a consensus client
+    // does, until the engine is idle again.
+    let engine = &node.inner.add_ons_handle.beacon_engine_handle;
+    let updated = crate::wait::poll_until(format!("the engine to accept the head {head}"), || async {
+        let updated = engine.fork_choice_updated(state, None).await?;
+        Ok((!updated.payload_status.is_syncing()).then_some(updated))
+    })
+    .await?;
     ensure!(
         updated.is_valid(),
         "forkchoice update to the head {head} the restarted node loaded from disk is not valid: {}",
```

**Affected files.** `crates/e2e-test-utils/src/setup_builder.rs` (and, for the optional part, the node launcher's `check_pipeline_consistency`).

**Alternatives considered.** Retrying the restart in the test is not possible (`StoppedNode::start` consumes the node and the failed node's data directory is removed), so Retc retries the whole scenario.

**In Retc today.** Test-only, no node code: `a_far_chain_survives_a_restart_between_chunks` (`crates/etc-node/tests/e2e/pow.rs`) runs the scenario in `far_chain_survives_a_restart_between_chunks_once` and runs it again, up to 5 attempts, only when the error contains `loaded from disk is not valid` and `SYNCING`; a retry prints a `retry` line to stderr. The comment on the retry has the `UPSTREAM SHIM` header. To remove: call the body directly.

---

## 10. Let `BackfillSyncBuilder::recover` ask for an unwind

**Problem.** A node that crashed on a fork's prefix has to be rolled back to the fork's base before anything reads its head (the `BlockchainProvider`'s cached best header, the network `Status`, the engine tree, the driver). `BackfillSyncBuilder::recover` is the only hook that runs early enough, but it receives the `ProviderFactory` and no pipeline, and Reth's own launch-time unwind pipeline (`create_provider_factory_with_recovery`, `launch/common.rs`) is built inside a closure nobody else can call.

**Proposed change.** Let `recover` return an optional unwind target that the launch runs with its own recovery pipeline, right after the consistency check and with the same resume and partial-trie handling, instead of `eyre::Result<()>`.

**Affected files.** `crates/node/builder/src/sync.rs` (`BackfillSyncBuilder::recover`) and `crates/node/builder/src/launch/common.rs` (`create_provider_factory_with_recovery`).

**Alternatives considered.** Unwinding in `build` is unsafe: the `BlockchainProvider` has cached the removed head and the engine tree starts from it. Queueing a recovery run at build works in production but answers the e2e harness's restated forkchoice update SYNCING for the whole run. Writing a `PipelineUnwind` record for Reth's launch to resume needs the exact stage list, which depends on the configuration.

**In Retc today.** `EtcBackfill::recover` calls `settle_fork_mark`, which unwinds with `unwind_pipeline` (`crates/etc-sync/src/backfill.rs`): Reth's launch recovery pipeline, composed as `build_unwind_pipeline` does: `DefaultStages` over no-op downloaders, consensus and EVM, the factory's prune modes, `EraStage` without a source before Headers, no disabled stage. The comment on `unwind_pipeline` has the `UPSTREAM SHIM` header. To remove: delete `unwind_pipeline` and return the target from `recover`.

---

## 11. Tell a block error from a bad delivery in the bodies downloader

**Problem.** The bodies downloader validates each body with `Consensus::validate_block_pre_execution` (`crates/net/downloaders/src/bodies/request.rs:193-203`) and treats any error as a bad response: it reports the peer and submits the same request again, at high priority, for ever (`request.rs:90-103`). The header commits the transactions and ommers by root, so once the roots match no other peer can deliver a better body. A rule of the block's own content (a signature, an uncle) that fails there stalls the Bodies stage and gets every peer that serves the genuine body banned, instead of failing the block.

**Proposed change.** Validate the delivery only, with `validate_body_against_header` (roots and withdrawals), or turn an error that is not a root mismatch into `StageError::Block`, so the pipeline unwinds and names the block as it does for an execution error.

**Affected files.** `crates/net/downloaders/src/bodies/request.rs`, and for the second form `crates/stages/stages/src/stages/bodies.rs`.

**In Retc today.** No shim module: `EtcConsensus::validate_block_pre_execution_with_tx_root` calls Reth's root checks only, and every block rule runs in `validate_block_post_execution` (`validate_content`, in `crates/etc-consensus/src/consensus.rs`). The cost is that a body that breaks a block rule is stored before the Execution stage refuses it, and that `import --no-state` applies none of those rules. To adopt: nothing has to move back; the rules could return to pre-execution if the downloader fails the block.

---

## 12. Recover the senders of downloaded blocks through the EVM config

**Problem.** `tx_iterator_for` recovers the senders of a block the tree downloaded with `try_into_recovered` (`crates/engine/tree/src/tree/payload_validator.rs:416-438`), which refuses a high-s signature at every height, while payloads go through the EVM config's iterator, which a chain can make fork-aware. A pre-Homestead block with a high-s signature is valid on Ethereum Classic and is refused when the tree downloads it.

**Proposed change.** Recover a downloaded block's senders through the same `ConfigureEngineEvm` iterator as a payload's, or give the recovery the block number and chain spec.

**Affected files.** `crates/engine/tree/src/tree/payload_validator.rs`.

**In Retc today.** No shim: payloads use Retc's iterator (`crates/etc-engine/src/payload.rs`), and a downloaded high-s block below Homestead is refused, which only a near sync below Homestead reaches (a known limitation in `docs/architecture/sync.md`).

---

## 13. A latest valid hash in an INVALID answer with a proof-of-work parent

**Problem.** `prepare_invalid_response` answers a zero `latestValidHash` whenever the invalid block's parent has a non-zero difficulty (`crates/engine/tree/src/tree/invalid.rs:84-97`), to mark the terminal proof-of-work block; an unknown parent now answers `null`. On a chain without Paris every parent has one, so a forkchoice update to a head above an invalid block says neither which block failed nor which one is the last valid, and the engine's events are the only other source.

**Proposed change.** Apply the zero-hash rule only when the chain has a Paris fork, and answer the parent's hash otherwise, as for a parent of zero difficulty.

**Affected files.** `crates/engine/tree/src/tree/invalid.rs`.

**In Retc today.** `Condemned` in `crates/etc-sync/src/driver/condemned.rs` records the blocks the engine's `InvalidBlock` events name, on a task of its own, so a near target given up as invalid can offer the parent of its lowest condemned block. Its doc comment has the `UPSTREAM SHIM` header. To remove: delete `Condemned::listen` and `record`, their call in `driver::spawn_with` and the lookup in `Driver::walk_end`, and take the block from the answer; the target's `Walk` stays, since it holds the total difficulty of that block, and so do `Condemned::condemn` and `first_in`, which the backfill's `Unwound` verdicts feed.

---

## 14. Keep the validated bodies below a bad block on a pipeline unwind

**Problem.** On `StageError::Block` the pipeline unwinds every stage to the failing stage's previous checkpoint (`crates/stages/api/src/pipeline/mod.rs:725-730`, then `:286-289`), which deletes the headers and bodies above it, the validated ones below the bad block included. A sync that wants to keep the valid prefix up to the bad block's parent must download those bodies again, from whoever still serves them.

**Proposed change.** Unwind the Headers and Bodies stages only to the bad block's parent, so a run to that block needs no download, or return the stored range in the unwind's result.

**Affected files.** `crates/stages/api/src/pipeline/mod.rs`.

**In Retc today.** No shim: a backfill run cut below a bad block writes the headers from memory and the Bodies stage downloads the bodies of that stretch again (`crates/etc-sync/src/backfill.rs`). If nobody serves them, the node keeps less (a known limitation in `docs/architecture/sync.md`).

---

## 15. Let the `eth` request handler read blocks the provider lacks

**Problem.** `EthRequestHandler` answers `GetBlockHeaders` and `GetBlockBodies` from its client alone (`crates/net/network/src/eth_requests.rs:172-281`: `header_by_hash_or_number`, `block_by_hash`). The blocks of the engine tree that are not canonical (a sibling that lost on difficulty, a reorged-out head) are not in the provider, so a peer that asks for one by hash gets nothing, although a peer that announced or was told of it may well do so. `BuilderContext::start_network_with_policies` installs the handler itself (the handler is installed at `crates/node/builder/src/builder/mod.rs:977`), so a node cannot put its own in front without repeating that function.

**Proposed API.** A block source on the handler, for what the client does not have:

```rust
impl<C, N> EthRequestHandler<C, N> {
    pub fn with_fallback(self, source: Arc<dyn BlockSource<N>>) -> Self;
}
```

or a `request_handler` hook on `start_network_with_policies`. The engine tree already holds the blocks (`TreeState`), so Reth's own node could answer them as well.

**Affected files.** `crates/net/network/src/eth_requests.rs`, `crates/node/builder/src/builder/mod.rs`.

**In Retc today.** `SideBlockServer` takes the requests the network manager sends to the handler, answers by-hash header and body requests for a block the provider lacks from the driver's recent blocks (`RecentBlocks`, installed through `PowNetwork::side_blocks`) and forwards the rest to Reth's handler. `start_network` in `network.rs` repeats Reth's `start_network_with_policies` (transactions manager, handler, peers file, task spawns) to wire it. To remove: delete the module and `start_network`, and call `ctx.start_network` again.

---

## 16. evm2: report the storage wipe of a creation over an account with storage

**Problem.** (Against `alloy-rs/evm2`, filed as [alloy-rs/evm2#1288](https://github.com/alloy-rs/evm2/issues/1288).) A CREATE can land on an account that has storage but a zero nonce and no code; the collision check looks at nonce and code only, so the account is replaced. Inside the block the old storage is gone (`mark_created_discarding_storage`, `crates/evm2/src/evm/state/mod.rs:834`: unloaded slots read as zero), but the wipe never reaches the consumer: `CacheDB::commit` treats it as a wipe (`crates/evm2/src/evm/db/cache.rs:165-167`) without emitting `storage_wipe` on the state stream (`crates/evm2/src/evm/state/stream.rs:80-82`), and `BlockState` records the account as `InMemoryChange` with `storage_was_destroyed` false (`crates/evm2/src/block/state.rs:96-119`). The exported bundle keeps the old slots, so Reth's plain state, hashed state and trie keep them and the state root differs from the one the block executed against.

**Proposed API.** None: emit the wipe, so the account is `DestroyedChanged` and `to_plain_state` has `wipe_storage` set. The issue has a failing test for `crates/evm2/src/block/ethereum/tests.rs`.

**Affected files.** `crates/evm2/src/evm/state/mod.rs` (`finalize_transaction_`), `crates/evm2/src/evm/state/stream.rs`, `crates/evm2/src/block/state.rs`.

**In Retc today.** No shim and no code in the node: the case cannot arise on Ethereum Classic mainnet or Mordor in practice ([known limitations](architecture/README.md#known-limitations)). 234 blockchain cases and 208 state test entries of the ECES fixtures hit it and fail with a state root mismatch; `KnownFailure::StorageDroppedOnCreation` in `crates/eces-tests/src/known.rs` expects exactly that, found from the fixture alone (an account of the pre state with a zero nonce, no code and a slot the final state lacks), and confirms it by the state root the run gets once that account's storage is wiped. To remove: when the evm2 version Reth uses has the fix, delete that variant, its arms, `dropped_storage` and `StateRootMismatch::if_wiped` with what computes it; the run then fails on every such case until the variant is gone.

---

## 17. alloy: read `mixhash` as the genesis mix hash

**Problem.** (Against `alloy-rs/alloy`.) `Genesis` (`alloy-genesis` 2.7.0, `crates/genesis/src/lib.rs:48`) reads the mix hash only as `mixHash`, from `#[serde(rename_all = "camelCase")]`. The genesis file of [EIP-7949](https://eips.ethereum.org/EIPS/eip-7949) names the field `mixhash`, and so does the [Ethereum Classic genesis format](https://github.com/etc-clients#ethereum-classic-genesis-file-format) built on it, so a file that follows the EIP loses its mix hash without an error and gets another genesis hash.

**Proposed API.** `#[serde(alias = "mixhash")]` on `Genesis::mix_hash`. With an alias, a file with both `mixhash` and `mixHash` fails with a duplicate field error, where the shim lets `mixhash` win.

**Affected files.** `crates/genesis/src/lib.rs`.

**In Retc today.** `chain_value_parser` in `parser.rs` reads the genesis text once with `read_genesis`, a copy of Reth's `parse_genesis` that keeps the text, and for a file in the format sets the `mixhash` that `read_mixhash` (`crates/etc-chainspec/src/genesis_format.rs`, with the `UPSTREAM SHIM` header) reads from it. To remove: delete `read_mixhash` and the branch that calls it, and replace `read_genesis` and the parse of its text with `parse_genesis`.

---

## Shims with no item above

* **A structured answer for an invalid payload.** The engine answers `INVALID` with the `Display` string of the consensus error alone, although Reth's tree does not cache a transient error as invalid, so the driver recovers the classification by parsing the string back (`crates/etc-consensus/src/shim/engine_error.rs`, `is_transient_validation_error`; its header has the removal steps). Nothing is proposed for it.
* **A generic `run_case` in Reth's `ef-tests`.** The blockchain-test runner of `ef-tests` (`testing/ef-tests/src/cases/blockchain_test.rs`) takes its chain spec from the closed Ethereum enum `ForkSpec` (`src/models.rs`, the `network` of `BlockchainTest`) and hardwires `EthEvmConfig` and `EthBeaconConsensus` in `run_case` and `pre_execution_checks`, so a chain with other forks, another EVM or another consensus cannot run the same fixtures. Ask: make `BlockchainTest` and `run_case` generic over the network type, the chain spec, the EVM config and the consensus (a trait that supplies them), with Ethereum's as the default, so that `ef-tests` also serves other chains. Downstream, `eces-tests` reuses `Case`, `Suite`, the result reporting and the fixture models of `ef-tests` and keeps a copy of `run_case` (`crates/eces-tests/src/shim/run_case.rs`) and a `BlockchainTest` with Retc's own network type (`crates/eces-tests/src/blockchain.rs`). The copy also checks what Reth's does not: the genesis block, the receipts of each block and the reason of each refusal, and it holds each block to its known failure, if any (Reth's now also runs the blocks after an invalid one, but checks only that a refusal happened). To remove: delete the module and call the generic `run_case` from `BlockchainTest::run`, once it checks the same.
* **Empty bodies answers.** Reth's bodies downloader reports a peer for an empty answer, which bans an honest peer that lacks a fork's bodies; `ExcuseEmpty` (`crates/etc-network/src/excuse_empty.rs`, installed by `EtcNetwork::fetch_client`) drops that report. Nothing is proposed for it.

# Retc architecture

`retc` is an Ethereum Classic (ETC) node that runs on **unmodified upstream Reth**. Reth supplies everything that is not ETC-specific: the database and static files, the staged sync pipeline, the engine tree (block validation, execution, persistence, reorgs), devp2p networking, the transaction pool and the RPC server. Retc adds the ETC chain specs, the Etchash, difficulty and uncle rules, an EVM configuration with ECIP-1017 rewards, and a proof-of-work "consensus layer" that lives inside the node. This page is the map; [Where to read next](#where-to-read-next) lists the documents that hold what the code cannot say.

## The central problem

Reth is built for a beacon-driven chain: its engine tree makes canonical whatever head a forkchoice update names, and nothing in Reth compares total difficulty (TD). ETC has no beacon client, so a node that only plugged in validation rules would follow the first valid chain it was told about, however light. Retc therefore runs the PoW driver (`etc_sync::driver`), a task that plays the consensus layer: it computes and stores TD, decides which chain is heaviest, and calls the engine's `new_payload` and `fork_choice_updated` itself. No Engine API server is started: the driver uses the engine's in-process handle directly.

## Crate map

| Crate | What it does | Share of Retc's code |
|---|---|---|
| `etc-chainspec` | The two networks, Ethereum Classic (chain id 61) and Mordor (63): genesis, the hard forks and the blocks they activate at, boot nodes and DNS discovery lists, what `--chain` accepts (a private chain's `minimumDifficulty` included) and the ETC difficulty formula. The other crates ask it which rules apply at a given block. | 4% (~0.8k) |
| `etc-consensus` | The rules a proof-of-work block must pass: the Etchash seal check, the difficulty check (the formula is in `etc-chainspec`), the uncle rules, and the required blocks (block hashes the chain must contain); it also picks the uncles a template carries. It is Reth's consensus implementation for ETC. | 7% (~1.1k) |
| `etc-etchash` | The Etchash algorithm: epochs with the ECIP-1099 epoch length, the verification caches, the light hash, the seal hash and the verifier that keeps the caches. It holds no consensus rule: `etc-consensus` decides what a block must satisfy. The full dataset (generation, file, mapping, retention) and the full hash are here too, for the miners and for checking submitted solutions. | 6% (~1.1k) |
| `etc-evm` | Block execution under ETC's rules: which EVM rule set applies at each block, the transaction types ETC accepts (legacy, access lists from Magneto, and EIP-1559 and EIP-7702 transactions from Wasp, with the base fee pinned to zero), and the ECIP-1017 block and uncle rewards. `EtcBlockAssembler` writes the block a template builds with the uncles its execution rewarded (Reth's assembler writes none). | 3% (~0.6k) |
| `etc-engine` | Adapts Reth's engine to proof of work. The engine is the part of Reth that executes new blocks, keeps forks in memory and writes the canonical chain; on Ethereum a consensus client feeds it through the Engine API. This crate defines what the engine is given instead (a whole PoW block with its uncles), keeps the total difficulty of every block (Reth stores none, and ETC chooses between chains by it), and fixes the distance (1,024 blocks) beyond which the engine catches up through Reth's staged pipeline instead of executing blocks one at a time. It decides nothing: `etc-sync` does. | 3% (~0.6k) |
| `etc-network` | The peer-to-peer layer: talking `eth/66` to `eth/68` with ETC peers, total difficulty in the handshake, and the blocks peers announce (`NewBlock`, `NewBlockHashes`), checked (seal, parent) before they go any further and relayed (a peer whose seal fails is disconnected), and the engine's side blocks served by hash. Its queue to the network manager carries import events both ways: the outcomes of peers' blocks and the announcements the driver makes (a mined block's). It reports what peers have; it does not choose a chain. | 6% (~1.0k) |
| `etc-sync` | Nakamoto consensus on the node's side: which chain is the real one (the valid chain with the most total difficulty) and how to get there from peers: choosing the peer to sync from, catching up, following announced blocks and reorganising to a heavier chain. Reth has none of it, because since the merge a consensus client tells it which head to follow. Most of the code is there because the head a peer proposes cannot be trusted: chains are downloaded and checked in verified chunks before Reth's pipeline is pointed at them. It also takes the node's own blocks (`etc_sync::local`) and tells the miner the sync phase and the uncle candidates. | 43% (~7.4k) |
| `etc-mining` | Miner infrastructure: the mining configuration, the miner's minimum gas price, the block template, the work registry, the gate that decides whether work is served, submission of solved work, the mining RPC methods and the pending block. It reaches the driver only through the operations `etc-sync` exports. | 9% (~1.6k) |
| `etc-cpu-miner` | The built-in CPU miner: search threads, the hash-rate meter and the dataset policy. It reaches the node only through the public API of `etc-mining` (and uses `etc-etchash` for hashing), the same API `eth_getWork` and `eth_submitWork` use. | 3% (~0.5k) |
| `etc-node` | Puts the pieces together into a Reth node and starts the driver; also Retc's commands, defaults and RPC adjustments. | 14% (~2.4k) |

The share is the crate's non-test code counted with [cargo-warloc](https://crates.io/crates/cargo-warloc) (about 17,100 lines with the 52 of the `retc` binary, which the table leaves out).

Retc builds against a published Reth release (named in [`reth-rev`](../../reth-rev)), taken as git dependencies on its tag (no checkout of Reth is needed; see [Building](../../README.md#building)); nothing in Reth is patched or forked.

Every `reth-*` entry of `[workspace.dependencies]` in `Cargo.toml`, and `jsonrpsee` (Reth's vendored copy), names the release's tag, `reth-rev` holds the tag and the commit, and `Cargo.lock` pins the commit. The evm2, alloy and reth-core (`reth-primitives-traits`) versions, and any `[patch]` section, are taken from that release's workspace manifest and must match it, otherwise their types do not unify. `scripts/check-reth-rev.sh` fails when the Reth entries disagree. To move to another release, put its tag and commit in `reth-rev`, change the tag in `Cargo.toml`, take those versions from the release's workspace manifest, run `cargo update` and fix the code in the same change. CI ([`ci.yml`](../../.github/workflows/ci.yml)) runs that check, then the "Upgrade contract" tests, which pin the Reth behaviour Retc relies on (six groups: the engine's error text, static files and checkpoints, unwind, forkchoice updates, the announcement of the node's own block and the mining methods that replace Reth's stubs), then the other tests, clippy and rustdoc.

```mermaid
flowchart TD
    node["etc-node"] --> sync["etc-sync"]
    sync --> net["etc-network"]
    net --> eng["etc-engine"]
    net --> cons["etc-consensus"]
    eng --> evm["etc-evm"]
    evm --> spec["etc-chainspec"]
    cons --> spec
    cons --> etchash["etc-etchash"]
    etchash --> spec
    node --> mining["etc-mining"]
    node --> cpu["etc-cpu-miner"]
    cpu --> mining
    cpu --> etchash
    mining --> sync
```

An arrow means "depends on", and a crate may use every crate it reaches by following the arrows. The compiler enforces them, which keeps three things true:

* **The network cannot steer the node.** It only reports blocks and peers; the driver reads them and decides. Nothing a peer sends reaches the engine without passing through `etc-sync`.
* **The engine adapter knows neither the network nor the sync**, only what both need from it: the block format, total difficulty and the backfill threshold.
* **The rules know no node.** `etc-chainspec`, `etc-etchash`, `etc-consensus` and `etc-evm` are tested without one; block execution is checked against recorded `evm t8n` runs (`crates/etc-evm/testdata/t8n/generate.py`).

## How Retc plugs into Reth

`EtcNode` (`crates/etc-node/src/lib.rs`) implements `NodeTypes` and `Node`. Its `EtcComponentsBuilder` implements Reth's `NodeComponentsBuilder` directly, so the consensus is built first and handed to the network: it takes Reth's Ethereum pool with an ETC validator, an ETC executor, consensus and network, and an idle payload service. Each row below is one Reth extension point.

| Extension point | Retc type | File | Explained in |
|---|---|---|---|
| CLI chain parser and extra args | `EtcChainSpecParser`, `EtcArgs` | `etc-chainspec/src/parser.rs`, `etc-node/src/lib.rs` | `retc --help`, `etc-node/src/cli.rs` |
| Consensus | `EtcComponentsBuilder` builds one `EtcConsensus` for the node and gives it to the network | `etc-node/src/lib.rs`, `etc-consensus/src/consensus.rs` | `etc-consensus/src/consensus.rs` |
| Executor and EVM | `EtcComponentsBuilder` builds `EtcEvmConfig` | `etc-node/src/lib.rs`, `etc-evm/src/shim/config.rs` | `etc-evm/src/spec.rs` |
| Network | `EtcComponentsBuilder` builds `EtcNetwork` (wraps Reth's `NetworkHandle`) with `EtcBlockImport` as the `BlockImport` and `SideBlockServer` in front of Reth's request handler | `etc-node/src/lib.rs`, `etc-network/src/network.rs`, `etc-network/src/shim/side_blocks.rs` | [sync.md](sync.md#network-block-import) |
| Payload types (what the engine is given) | `EtcPayloadTypes`, `EtcExecutionData`, `EtcPayloadValidator` | `etc-engine/src/payload.rs` | `etc-engine/src/payload.rs` |
| RPC add-ons | `EtcEthApiBuilder` (`totalDifficulty`), `net_version_module` (`net_version`), `correct_chain_config` (`eip158Block` in `debug_chainConfig` and `admin_nodeInfo`), `gas_price_module_with` (`eth_gasPrice` and `eth_maxPriorityFeePerGas`), `filter_module` (block and log filters that follow reorgs), `syncing_module` (`eth_syncing`), `block_by_hash_module` (side blocks by hash), the mining methods and the `pending` block of `etc-mining` installed over Reth's stubs with `add_or_replace_if_module_configured`, `NoopEngineApiBuilder`. The same hook starts the template service (`etc_mining::spawn`) | `etc-node/src/lib.rs` (`add_ons`), `etc-node/src/rpc.rs`, `etc-node/src/filter.rs`, `etc-node/src/gas_price.rs`, `etc-mining/src/lib.rs` | `etc-node/src/rpc.rs` |
| Launcher backfill hook | `EtcBackfill`, passed to `engine_api_launcher().with_backfill` | `etc-sync/src/backfill.rs`, `etc-node/src/launch.rs` | [sync.md](sync.md#the-backfill) |
| Node-started hook | `driver::spawn_with` starts the driver, the TD indexer and the reporter | `etc-sync/src/driver.rs`, `etc-node/src/launch.rs` | [sync.md](sync.md#the-driver) |
| Extra database table | `EtcHeaderTotalDifficulties` (`td::EtcTables`) | `etc-engine/src/td.rs` | [sync.md](sync.md#total-difficulty-store) |
| Offline subcommands | `etc_node::offline_components` builds `EtcEvmConfig` and `EtcConsensus` for `import`, `stage run` and the rest | `etc-node/src/launch.rs` | `etc-node/src/launch.rs` |
| Transaction pool | `EtcPoolBuilder` with the validator `pool::etc_validator`, which reads the miner's price cell, and Reth's maintenance over `pool::bound_reinjection`; `pool::reconcile_unnotified_heads` after a backfill run | `etc-node/src/shim/pool_builder.rs`, `etc-node/src/pool.rs` | `etc-node/src/pool.rs` |
| Payload service | Reth's `NoopPayloadServiceBuilder`: the driver never sends payload attributes. Mining templates are built in `etc-mining` (`TemplateBuilder`) on `ConfigureEvm::create_block_builder`, with uncles, the real difficulty and a gas limit that moves toward the configured target | `etc-node/src/lib.rs`, `etc-mining/src/template.rs` | `etc-mining/src/template.rs` |

### Runtime pieces

```mermaid
flowchart LR
    peers["ETC peers"]
    net["Reth network<br/>EtcNetwork, EtcBlockImport"]
    drv["PoW driver"]
    eng["Reth engine tree"]
    pipe["Reth pipeline<br/>via EtcBackfill"]
    rules["EtcConsensus<br/>EtcEvmConfig"]
    db[("database and static files")]
    td["TdStore"]
    idx["TD indexer"]
    rpc["RPC"]

    peers <--> net
    net <--> drv
    drv -->|"new_payload, fork_choice_updated"| eng
    eng -->|"backfill when far behind"| pipe
    eng --> rules
    pipe --> rules
    eng --> db
    pipe --> db
    drv --> td
    eng -->|"canonical state"| idx
    idx --> td
    rpc -->|"totalDifficulty"| td
    td -.- db
```

## The life of a block

A block announced at the tip whose parent the node already has. Why each step exists is in [sync.md](sync.md), which also covers unknown parents and far-ahead heads.

```mermaid
sequenceDiagram
    participant P as Peer
    participant N as Reth network
    participant I as EtcBlockImport
    participant D as PoW driver
    participant T as TdStore
    participant E as engine tree
    participant C as EtcConsensus and EVM

    P->>N: NewBlock
    N->>I: on_new_block
    Note over I: blocking pool runs parent rules, seal and body checks
    I->>D: announcement over broadcast channel
    I->>N: ValidHeader when the parent is known and the block is near the head, relay NewBlock to sqrt of peers
    D->>T: parent TD, computed and stored if missing
    Note over D: td = parent TD + difficulty, precheck window, future-block queue,<br/>uncle ancestors found, body checked against the header
    D->>E: new_payload with EtcExecutionData
    E->>C: header, parent and body rules
    E->>C: execute block, post-execution checks
    E-->>D: VALID
    D->>T: insert hash and td
    alt td beats the head by is_better_head
        D->>E: fork_choice_updated head, safe 0, finalized 0
        E-->>D: VALID, block is canonical
    else not heavier
        Note over D: stays a side block in the tree
    end
    D->>N: ValidBlock outcome, NewBlockHashes to the rest
```

## Known limitations

What Retc does not do, or does only in part. Each item states its scope; the linked document has the detail. Most come from running on unmodified Reth and have an upstream ask in [`UPSTREAM_SHIMS.md`](../UPSTREAM_SHIMS.md).

**By design**

* **No snap sync and no datadir import.** A node executes every block from genesis or imports an RLP export. Retc speaks no snap version: the peers on both networks serve snap/1, and Reth's snap/2 needs block access lists, which ETC does not have.
* **No MESS (ECBP-1100).** The fork rule is the heaviest valid chain ([sync.md](sync.md#why-a-driver)); both networks' MESS windows are closed.
* **Mining beside Reth's no-op payload service.** Templates are built in `etc-mining` and a solved block enters through the driver like a peer's block, so it is executed twice (build, then import).
* **Mining pauses for a backfill run and waits for the head's total difficulty.** The engine buffers payloads during a run and drops them after it, so no work is served then and a solution submitted then is refused; a run starts only for a chain the driver verified as heavier. Reth stores no total difficulty, so after a backfill mining also waits until the indexer has written the head's.
* **`pending` beyond block and header queries** (`eth_call`, `eth_estimateGas`, balances, nonces and the like) runs on Reth's pending block: the real difficulty, but Reth's timestamp and no uncles.
* **Not implemented:** pushing work to URLs, and the `miner_*` setters other than `miner_setGasPrice`.

**Inherited from Reth**

* **RPC reward traces after Atlantis** (`trace_block`, `trace_filter`, the otterscan methods) use Ethereum's reward ladder; state uses ECIP-1017 ([item 3](../UPSTREAM_SHIMS.md#3-ethblockexecutornew_with_rules-and-a-post-block-reward-hook)).
* **The receipts root is not verified before Atlantis**, because those receipts commit to per-transaction state roots that Reth does not compute; the logs bloom is verified for every block, and the node warns once. For the same reason, mining a custom chain before Atlantis writes a status-receipts root that other nodes reject in blocks with transactions; the node warns when it first serves such work.
* **A creation over an account that has storage, nonce 0 and no code keeps the old storage in the state.** evm2 discards the storage inside the block but does not report the wipe, so Reth keeps the slots and the state root differs from the block's ([item 16](../UPSTREAM_SHIMS.md#16-evm2-report-the-storage-wipe-of-a-creation-over-an-account-with-storage)). It does not arise on Ethereum Classic mainnet or Mordor in practice: such an account could only be created before Atlantis, and a creation landing on one needs a 160-bit preimage; Mordor has EIP-161 from genesis.
* **Transactions without replay protection (pre-EIP-155) are accepted over RPC**; Reth has no switch to refuse them.
* **A pooled transaction its sender can no longer pay is queued, not dropped.** It is mined if the balance returns, and until it leaves the pool the sender's pending nonce counts it. A peer's leaves within 3 to 6 hours; one sent through the node's RPC stays until its nonce is used, it is replaced or evicted, or the node restarts, unless `--txpool.nolocals` is set.
* **Polling filters never return `removed: true` logs**, and remember the last 1,024 canonical blocks: after a deeper reorg below the last poll they deliver from the oldest of those.
* **`eth_getBlockByHash` serves side blocks among the last 128 the engine executed** only; older side blocks, or ones held across a restart, answer `null`.
* **A pre-Homestead block with a high-s signature is refused when the engine downloads it**, which affects only a near sync below Homestead; payloads and the backfill apply the fork rule ([item 12](../UPSTREAM_SHIMS.md#12-recover-the-senders-of-downloaded-blocks-through-the-evm-config)).
* **A reorg across many persisted blocks is slow.** Reth's `on_new_head` rebuilds each persisted old-chain block with one state root, so the cost grows with the square of the depth, on the engine thread. Retc keeps the newest 128 to 178 canonical blocks in memory, so ordinary reorgs are unaffected. Measured on a synced Mordor datadir (Apple M5 Max, release build): 128 persisted blocks 0.45 s, 500 blocks 6.9 s, 1,000 blocks 27 s; Classic is expected to cost more per block. The node still converges to the heavier chain. A crash between Reth's removal of the old chain and its save of the new one restarts the node on the fork point, from where it syncs the new chain again ([item 8](../UPSTREAM_SHIMS.md#8-smaller-items)).
* **Side chains stay in the engine's memory until a backfill run ends**, since Reth prunes them only below a finalized block and the driver names none. The cost is the network's uncle rate in executed blocks ([sync.md](sync.md#finality)).
* **A pipeline unwind stores a finalized block.** Reth saves the unwind target as finalized and safe, so the RPC tags return it; fork choice and side-chain pruning are unaffected ([sync.md](sync.md#finality)).
* **Reth's offline `import`, `re-execute` and `stage` skip the uncle ancestry rules** and say so; `retc import-checked` applies them. `import --no-state` also skips the rules of a block's own content, which run after execution ([sync.md](sync.md#where-a-block-rule-is-checked)).
* **Inherited names.** The data root is `reth/<chain id>`, the configuration file `reth.toml`, the environment variables `RETH_*`, metrics are prefixed `reth_`, and some fixed lines of Reth's output say `reth`.
* **Log noise on some stops and invalid blocks.** Stopping the node during a backfill run can log up to three Reth ERROR lines ("Persistence service failed", "Termination failed", and "download channel closed" from the Bodies stage); the writes are rolled back and the restart resumes the run. An invalid block can log "Receipt root task received incomplete receipts" just before the warning that rejects it. Both are harmless ([item 8](../UPSTREAM_SHIMS.md#8-smaller-items)).

**Operational**

* **`import-era` has no ERA host**, because none is published for Ethereum Classic.
* **A restart loses the chunk being downloaded** and the unfinished part of the sub-chunk being written; the node resumes from its persisted head ([sync.md](sync.md#what-a-restart-loses)).
* **Right after a backfill, fork choice waits for the head's total difficulty** to be indexed: a block on top of the head is unaffected, a block off its branch waits as a side block. Until then the first `Status` of a fresh start can carry total difficulty 0 ([sync.md](sync.md#total-difficulty-store)).
* **Records of invalid blocks are in memory only**, so after a restart the same bad claim is tried once more ([sync.md](sync.md#limits-and-accepted-risks)).
* **A block invalid by its header makes the node refuse the claim it is in**, not only that block: the valid headers below are not adopted from that peer, and any peer that announces the valid parent takes the node there ([sync.md](sync.md#limits-and-accepted-risks)).
* **A block whose uncle ancestors the engine no longer holds** (an old side branch) is retried for a minute and then dropped, without being cached as invalid.
* **Blocks dated 15 to 30 seconds ahead are held** (up to 256) and imported when due, without relay or penalty; blocks further ahead are dropped and judged again when announced again ([sync.md](sync.md#following-the-tip)).
* **On a private chain at the difficulty floor a fast CPU miner outruns the clock**: each block is dated one second after its parent and peers refuse blocks too far in the future. Difficulty adjustment prevents it on Classic and Mordor.
* **A dataset file is trusted by name, size and magic.** A corrupt file of the right size makes the node refuse valid external solutions; deleting it has it regenerated.
* **A wrong checkpoint takes the node off the network**, since every honest peer then shows another block. A release cuts its checkpoint from several endpoints that must agree, and `--etc.no-checkpoint` is the remedy ([cheap-chain.md](cheap-chain.md#the-per-release-checkpoint)).

**Bounded resource use**

* **A peer can make the node download forged headers** without proof of work: up to 600,000 headers (about 485 MB) for one claim, holding the single resolution slot for up to about 51 minutes and only by serving at least 200 headers a second. Nothing is written before the chunk is linked and sealed, and the claim and peer then rest ([sync.md](sync.md#3-the-walk-chaincollect)).
* **A source that withholds a body holds the backfill for 5 minutes**, after which the run is given up, the node rests on the last block it can keep, and the claim and source rest for an hour ([sync.md](sync.md#stalled-runs)).
* **A peer that disagrees at a chunk tip costs one more resolution**, bounded by twice the first one's time plus 30 seconds ([cheap-chain.md](cheap-chain.md#comparing-the-claimants-at-the-chunk-tip)).
* **Future-nonce transactions are bounded by the queued sub-pool** (10,000 in all) rather than per sender, because Reth has one per-sender limit, raised to 10,000 so that reorgs re-inject in full.

**Residual security risks**

* **Fork depth is bounded.** A heavier fork may attach at most 90,000 blocks below the local head for a near head (`FORK_VERIFY_DEPTH`) and 500,000 for a far one (`MAX_FORK_DEPTH`); a deeper one is refused, the node warns, and the remedy is a required block or rewinding the node. A fork that overtakes the local head only after more than 100,000 blocks is refused the same way ([sync.md](sync.md#limits-and-accepted-risks)).
* **Above the highest required block, a cheap chain can be followed** when the peer claiming the most work serves one and no compared peer shows the honest chain at the chunk tip. Below the release's checkpoint and its ladder such a chain is refused; one honest peer among those compared is enough above it, and the node warns when the checkpoint is far below the claimed heads ([cheap-chain.md](cheap-chain.md#the-per-release-checkpoint)).
* **A cheap chain as tall as the honest one** makes the honest head a near claim, refused when its fork is deeper than 90,000 blocks and no required block lies above the fork ([cheap-chain.md](cheap-chain.md#deep-forks-and-shorter-heavier-chains)).
* **A database already on a cheap chain past the checkpoint is reported, not unwound**: the operator decides ([sync.md](sync.md#required-blocks)).
* **The backfill verifies every block's state root only in a fork's window and in each chunk's last 128 blocks.** Elsewhere Reth's Merkle stage checks each sub-chunk's last block, so a false root deeper in a chunk is accepted only under more than 128 sealed blocks built on it ([sync.md](sync.md#limits-and-accepted-risks)).

## Where to read next

| Document | Covers |
|---|---|
| [sync.md](sync.md) | The PoW driver (why it exists, network block import, fork choice, finality, the TD store, peers) and catch-up to a far head: anchored chunk sync, the backfill's write, unwind and crash recovery, required blocks, invariants and accepted risks. |
| [cheap-chain.md](cheap-chain.md) | The cheap-chain attack on initial sync: why anchored chunk sync is exposed, what Retc does about it, and what stays open. |
| [`UPSTREAM_SHIMS.md`](../UPSTREAM_SHIMS.md) | The shims Retc carries for lack of an extension point in Reth (two against `alloy-rs/evm2`, one against `alloy-rs/alloy`), and the generic upstream change that would let Retc delete each. |

Everything else (fork schedule, Etchash, difficulty, uncles, execution, rewards, the pool, the task model) is documented where it lives, in the module docs of the crates.

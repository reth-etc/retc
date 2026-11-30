# Sync: the PoW driver and anchored chunk sync

Ethereum Classic has no consensus layer, but Reth's engine tree expects one to decide which head is canonical and to feed it blocks. In Retc that role is an in-process task, the driver, together with the network-side block import and the total-difficulty store. This page gives the reasoning behind them and behind anchored chunk sync, the way the node catches up to a far head, which has no counterpart in Reth. Constants, state and handler order are in the code.

Code: `crates/etc-sync/src/driver.rs` and `driver/*.rs` (the driver), `link.rs` (what joins the driver and the backfill), `backfill.rs` (the engine's backfill), `fork_mark.rs` (the one small persistent record), `crates/etc-network/src/network.rs` (block import), `crates/etc-engine/src/td_table.rs` (total difficulty).

Related: the cheap-chain attack on initial sync in [cheap-chain.md](cheap-chain.md); the map of crates in [README.md](README.md).

## Why a driver

Reth drives the chain through `ConsensusEngineHandle::{new_payload, fork_choice_updated}`. Two properties of the engine tree make that unsafe for proof of work without something in front of it:

* **It never compares work.** A valid head named by a forkchoice update (FCU) becomes canonical, however light its chain.
* **It checks the seal before the parent.** In `payload_validator.rs`, `validate_header` (which includes the Etchash seal) runs before `validate_header_against_parent`, so a block at a number a peer chose makes the node build the Etchash cache of that epoch: seconds of CPU and tens of MiB.

So Retc decides the head itself and filters what reaches the engine. The driver's invariants:

1. **No FCU names a block that does not beat the local head by `is_better_head`**, read when the update is sent.
2. **No block reaches the engine before the seal-free precheck and the body check.** `Driver::insert` is the only caller of `new_payload`.
3. **A peer's total difficulty is a hint.** It ranks sync candidates. A block's stored TD is always its parent's TD plus its own difficulty, and a catch-up head is weighed by work the driver verified.
4. **No update is made while the comparison is impossible.** If the local head's TD is not indexed, no peer becomes a catch-up target and a block off the head's branch is held as a side block.
5. **A hash is recorded as invalid only for a property its header commits to.** A body that does not match its header, a transient error and a block outside the window never reach the invalid set. `Driver::reject` is its only writer, and the compiler confines the field to `driver/live.rs`.
6. **Safe and finalized are always zero.** Proof of work has no finality, and a heavier chain must win however deep it forks.
7. **Only blocks that passed the difficulty check against a known parent and lie near the head (at most 7 below it, 32 above) are relayed, with the total difficulty the node computed.** A block that becomes the head or a side block goes in full to about the square root of the peers and by hash to the rest; a block that was future on arrival is not relayed.
8. **A head reached by sync is announced once, by hash.** Sync bypasses the relay of rule 7, so when the engine answers `VALID` for a sync target that is the local head, the driver queues one `NewBlockHashes` announcement for it (`LiveState::announce_synced_head`). Peers within their fetch window fetch it; peers further behind learn the head from the next block or their own sync.

## The driver

One critical task, `etc-pow-driver`, races eight inputs in a `select!`: peer events, announcements, fetch results, the resolution result, required-block checks, backfill verdicts, the node's own blocks and a 5-second tick. The rules that keep it live are in the module doc of `driver.rs`. Two choices need a reason:

* **Per-concern state in private structs** (`PeerState`, `FetchState`, `LiveState`, `SyncState`), each in its own module and reached from the others only through `pub(super)` methods, so the compiler holds the boundaries: catch-up code cannot write the invalid set. There are four because the three `FuturesUnordered` sets polled in one `select!` need disjoint borrows.
* **Verdicts are drained before the select**, so a target is given up before its FCU would be sent again.

## Network block import

`EtcBlockImport` is Reth's `BlockImport` hook for `NewBlock` and `NewBlockHashes`. It is a stateless filter: it checks headers and the body against its header, never executes anything and never decides the head. It keeps junk away from the driver and decides whether the peer is penalised and whether the block is relayed.

```mermaid
flowchart TD
    A["NewBlock from peer"] --> B{"seal permit free?<br/>SEAL_CHECK_LIMIT = 64"}
    B -- no --> X1["drop silently"]
    B -- yes --> C["blocking pool: read parent header and head number,<br/>run parent rules if the parent is known"]
    C --> D{"parent known and<br/>number + 1024 below head?"}
    D -- yes --> X2["ignore: no seal check, no forward, no penalty"]
    D -- no --> E{"parent unknown?"}
    E -- yes --> F{"number above head + 1025<br/>or below head - 6?"}
    F -- yes --> F2{"body matches header?"}
    F2 -- yes --> G["forward to driver without a seal check<br/>no relay, no outcome"]
    F2 -- no --> P
    F -- no --> H
    E -- no --> H["parent rules, then seal, then body"]
    H --> I{"result"}
    I -- "timestamp 15 to 30 s ahead" --> X5["seal + body, then forward to driver<br/>no relay, no outcome"]
    I -- "timestamp over 30 s ahead" --> X3["ignore, no penalty"]
    I -- invalid --> P["outcome Err: peer gets BadBlock"]
    I -- valid --> J["forward to driver"]
    J --> K{"parent known, parent TD known,<br/>and head - 7 <= number <= head + 32?"}
    K -- yes --> R["outcome ValidHeader with TD = parent TD + difficulty:<br/>relay NewBlock to sqrt of peers"]
    K -- no --> X4["not relayed, no outcome"]
```

The order, and why:

1. **Permit first.** The excess is dropped, not buffered, so a flood cannot build epoch caches in parallel and starve honest validation.
2. **Parent rules before the seal, when the parent is known.** They are cheap and pin the number to `parent + 1`, so a peer cannot choose the height at which a seal is verified.
3. **Distance gate on a known parent.** Every historic canonical block is a known parent, so a forged child of an old block would pass the parent rules for free and make the seal check build a historic cache. A child more than `MAX_BACKFILL_RUN_THRESHOLD` (1,024) below the head is ignored, without penalty, since an honest peer may announce a stale uncle.
4. **Unknown parent: forward without a seal check** when the number is far above the head (a catch-up candidate) or more than `MAX_UNCLE_DEPTH` below it, because the peer chose that height. The body is still checked against the header; a mismatch is penalised, since the engine would otherwise judge the genuine block invalid for good once the hash was used.
5. **Relay only with a known parent, inside the window.** A seal alone proves work at whatever difficulty the header claims; with a known parent the difficulty was checked. The relayed TD is the parent's plus the block's own, never the peer's claim. The 1,024 gate decides what reaches the driver; the relay window decides what is propagated. A timestamp up to 30 seconds ahead is seal-checked and forwarded without relay; beyond that the block is ignored, as is one whose uncle ancestors are not available yet, because a miner's skewed clock is not the peer's fault.

After the import the driver completes the relay in the shape the reference client uses: a `NewBlock` with a known parent was already sent in full by the network edge, so the driver adds the hash announcement; any other block (fetched by hash, or on a side parent) gets the full block (`Outcome(ValidHeader)`) and then the hash (`Outcome(ValidBlock)`), inside the same window, read after the import.

A peer that sends a block whose own header fails the Etchash check is disconnected (`UselessPeer`) besides the reputation penalty, as the reference client does. A wrong difficulty, a mismatched body, a block ahead of the clock or one with missing ancestors is penalised or ignored but keeps the connection. `build_network` installs the disconnect (`EtcBlockImport::disconnector`) once the network is started.

**Serving side blocks.** Reth's `eth` request handler reads the provider alone, which holds only the canonical chain. A front handler (`SideBlockServer`, `etc-network/src/shim/side_blocks.rs`) answers `GetBlockHeaders` and `GetBlockBodies` by hash from the driver's recent blocks (the last 128 the engine executed) when the provider lacks the hash, and passes every other request to Reth's handler. By-number requests stay canonical. A header request by hash for a side block returns its header, followed by its ancestors for a falling walk without skip.

The channel into Reth's network manager is one `BlockImportEvent` queue shared by the import hook (outcomes of peers' blocks) and the driver (announcements of mined blocks), so the manager sees them in the order they were sent.

`EtcNetwork` wraps Reth's `NetworkHandle` because Reth calls `update_status` with total difficulty zero, and proof-of-work peers choose sync sources by advertised TD. It rewrites the TD from the `TdStore` and drops an update whose head has no known TD rather than advertise the new hash with zero. `build_network` also offers only `eth/66` to `eth/68` (`eth/69` dropped TD from `Status`), advertises the spec's network id (1 or 7) rather than the chain id, and does not give the required blocks to Reth's peer filter, which checks nothing on those versions (see "Required blocks").

## Where a block rule is checked

`EtcConsensus::validate_block_pre_execution` checks only that the body is the header's (transactions root, ommers hash, no withdrawals), which is what another delivery could fix: Reth's bodies downloader retries an error there for ever and reports the peer each time. Every rule a delivery cannot fix runs in `validate_block_post_execution`: no chain id before Die Hard, low-s signatures from Homestead, the uncle count, depth and duplicates, each uncle's header rules and seal (`validate_content`), then the uncle ancestry rules (which can be transient). So a body that breaks a block rule is stored by the Bodies stage and refused by the Execution stage as a bad block, and the engine refuses it after execution and caches it as invalid. The engine refuses a high-s signature earlier, when it recovers the senders. The uncle depth is checked before any uncle's seal, so a seal is checked at most seven numbers below the block.

A block enters the consensus's cache of recent blocks, the uncle ancestry source for side branches, only at the end of post-execution, so every entry passed its rules and its parent passed first. The executor credits uncle rewards before the uncles are checked, with wrapping arithmetic; an invalid uncle still fails the block. Reth's `import --no-state` runs no Execution stage, so it applies none of these rules.

## Fork choice

`is_better_head`: the heavier chain wins; at equal TD the lower block number wins. On a full tie (equal TD and number) a head by a local author (the configured `--miner.etherbase`, mining or not, or a `--txpool.locals` address) stays, a block by a local author takes the head, and between two other authors a coin decides. A deferred candidate is held to the same rule, and a tie it already won against the same head is not tossed again. The FCU is `{ head, safe: 0, finalized: 0 }` and is sent only when the comparison favours the candidate.

**Reorgs near the head.** A branch that overtakes the head has its blocks inserted as they arrive, each with its cumulative TD; the first block that beats the head gets the FCU and the tree reorgs. The tree keeps the newest 128 canonical blocks in memory (`MEMORY_BLOCK_BUFFER_TARGET`, with the persistence threshold 50 above it), so a reorg inside them is cheap; one across persisted blocks costs time quadratic in its depth ([README.md](README.md#known-limitations)). Operator values for `--engine.persistence-threshold`, `--engine.memory-block-buffer-target` and the backpressure threshold are raised to these floors. Blocks the driver connects itself (up to 1,024 ancestors) have no depth limit; deeper forks go through catch-up. A pruned node cannot reorg below its pruned height, so `--full` and `--minimal` keep `FORK_VERIFY_DEPTH` (90,000) blocks; a deeper unwind is refused by Reth before anything is written and the driver turns it into `UnwindRefused`.

**A lighter sibling** is inserted, its TD stored and the block relayed, and no FCU follows: it stays a side block. The driver offers it to the miner as an uncle candidate.

**Forkchoice answers.** `Valid`: done. `Invalid`: the candidate is dropped (catch-up also rejects the peer and offers the valid end of the walk, below). `Syncing`, `Accepted` and a failed call are not verdicts: the candidate is kept and re-sent on every tick, up to `MAX_DEFERRED_ATTEMPTS`, compared with the local head each time. This is needed because a tip block is known from its insertion on, so no later announcement would bring it back.

**The valid end of a fork.** Condemning a block condemns nothing below it. When a block of a chain being adopted is found invalid, the highest valid block below it is offered for the head with the TD the node verified for it, and becomes the head only if it beats the head then. A batch of connected ancestors offers the last one the engine accepted; a near walk offers the parent of the block the engine named (see "Near deep forks"); the backfill ends its chunk there (see "The backfill"). A walk's end never latches the sync phase and never wins a full tie, since its author is not kept.

**While the head's TD is not indexed** the driver does not guess: a block on top of the head is unaffected (its parent TD is computed), a block off the head's branch is held as a side block and retried when the TD arrives. This happens after a backfill, until the indexer catches up.

### Finality

Proof of work has no finality: a valid chain with more TD wins however deep it forks. The driver therefore never names a safe or finalized block, which in Reth means:

* Nothing becomes irreversible by the node's decision: any valid heavier chain is accepted.
* Side chains stay in the tree's memory until a backfill run, because the tree prunes non-canonical blocks only below the finalized block. The cost is the network's uncle rate in executed blocks.
* The `safe` and `finalized` RPC tags are absent.

One Reth path sets a finalized block without the driver: a pipeline unwind saves its target as finalized and safe when none is stored or the target is lower, and the provider loads it on restart. The RPC tags then return that block and the tree keeps its changeset cache down to it. Side chains are still not pruned by it (the tree reads the finalized hash of the last FCU, which is zero) and a reorg below it is still accepted, so the chain still follows the most work. Reth has no API to clear it.

## Following the tip

**Known and held.** `Driver::has_block` asks whether the engine holds a block; the stored TD only weighs. The TD table is persisted and keeps every block the driver inserted, while the tree's side blocks are in memory only (dropped at restart, pruned by a backfill run, removed by a deep reorg), and the provider sees only the canonical chain. A block known by TD alone would never be fetched again. `LiveState::inserted` mirrors the tree's side blocks in this process and is cleared when a backfill run ends; at worst one block is fetched again and Reth answers `AlreadySeen`.

**The window.** An announced block must lie within `MAX_ANCESTORS` (1,024) of the head before any ancestor is requested. With the network edge's distance gate this keeps every seal check within one epoch of the head's. A block outside it is dropped without caching it as invalid and without reporting the peer, since the local head's position decides it. Reth's `FullBlockClient` checks the seal before the number link, so the ancestor fetch runs over `WindowRules`, which refuses a number outside the window first.

**Ancestors.** A block whose parent the engine lacks has its ancestors fetched newest first and inserted oldest first. When the batch stops below the tip (an ancestor refused, invalid, postponed or answered `SYNCING`), the last ancestor the engine accepted is compared with the head instead, so a reorg is decided on verified work either way. A block beyond the window is a catch-up candidate, never the start of a fetch.

**Postponed blocks.** The engine's verdict on a hash sticks ("links to previously rejected block"), so a block that cannot be judged yet is held instead of sent: one whose uncle ancestors are not found yet (`EtcConsensus::missing_uncle_ancestor`, asked before the engine) and one the engine answers `Invalid` for a transient error. They are retried on later ticks, up to a minute, without caching or penalty. Reth does not cache a transient error but answers `INVALID` with the error's `Display` only, so `is_transient_validation_error` recognises the message; its tests pin the strings.

**Future blocks.** A block dated more than 15 and at most 30 seconds ahead of the clock is held in one LRU of 256, after the parent rules and a seal check, so each entry costs a real block of work. A child of a held block is held with it. Every tick imports the held blocks within 15 seconds of the clock, in number order; a block is never sent to the engine early, so it is never cached as invalid. While a backfill run is active the queue is kept but not tried.

**The node's own blocks.** A sealed block reaches the driver through `etc_sync::local` and goes through the same `import` as a peer's block, with origin `Local`. It is dropped, counted in `LocalStats`, when the engine already holds it, during a backfill run (the engine would buffer and then prune it), or when its parent or the parent's TD is unknown. It is never postponed and nobody is penalised for it; a valid one is announced (`NewBlock` to about the square root of the peers, then the hash to the rest). It is never held to the clock (`EtcConsensus::exempt_own_block`); a peer may drop it until its own clock catches up. The same input carries what the miner reads: the sync phase and the uncle candidates.

**The sync phase.** For the mining gate the driver publishes `SyncPhase`: `Syncing` while a resolution is in flight, a sync target is set, or a far sync is between chunks; `Idle` otherwise, so a node with no peers mines on its head from boot. It latches (`Latched`) when the engine answers `VALID` for a target that is the claimed head itself and no eligible peer claims more work, or when a peer's block becomes the head. A target given up goes back to `Idle` without latching. Backfill runs and the head's TD are read by the gate itself.

## Total difficulty store

**Why.** A proof-of-work node needs TD for fork choice, the `Status` handshake, `NewBlock.td` and RPC `totalDifficulty`. Reth no longer provides it: `header_td` was removed, the `HeaderTerminalDifficulties` table is deprecated and no longer unwound, and the TD column of the `Headers` static files is written as zero.

**What.** `EtcHeaderTotalDifficulties` maps block hash to TD, in a table outside Reth's `Tables`. Keyed by hash, a value never changes: unwinds and reorgs revert nothing and a competing block's TD lives next to the canonical one.

**The indexer** exists because the backfill writes headers through the pipeline without canonical-state notifications. It stores canonical blocks in batches and, when it reaches the head, calls `NetworkHandle::update_status` through a callback from the driver, so a peer always sees a head with the TD that belongs to its hash. A head whose TD another writer stored (a backfill run stores its chunk's) is reported by the next poll, within 5 s. Until then `Status` keeps the previous head and fork id, a valid pair. The first `Status` of a node whose head TD is not stored is the one place a zero can still be advertised.

**Resuming.** There is no stored cursor. The frontier is found by binary search for the highest canonical block whose TD is stored, which works because "stored" is contiguous along the canonical chain: the indexer stores in order, the driver stores a block's TD only on a parent whose TD is stored, and the backfill stores the TD of every block of a chunk it wrote.

## Peers

A peer is a sync source when its `Status` carried a TD, it claims more than the local head and a head the node lacks, it is not cooling down, and it has shown the required blocks it owes. The best claim wins, except after a resolution that produced no target (then one eligible claim is picked at random, alternating with the best) and after a chunk (the peer that gave it is passed over while another is eligible). A claim moves up only when a `NewBlock` carries a higher TD, and never while the peer cools down. Peers the operator gave as trusted come first and are held to every rule.

The principle: **blame only what is provable, and cool down what is merely unwanted.** A peer is reported when it said something false to a request aimed at it, when its chain provably contradicts its claim, or when a header fails its seal. A slow or missing answer, a future timestamp, a body that does not match its header, a claim that turned out lighter or a block outside the window costs at most a cooldown, and nothing is cached as invalid. The driver never bans a peer itself; penalties go through Reth's reputation system. The detail per outcome is in `driver/catch_up.rs`.

**Transaction gossip.** Reth takes none while it counts the node as initially syncing, which it does from every start until a block becomes canonical. The driver marks the network idle once a peer is connected, none claims more work than the local head and no backfill run is active, so a node already at its peers' head takes gossip at once.

`pow_peers_config` adapts Reth's reputation defaults to a network where a node may have a handful of peers: timeouts cost nothing (Reth's weights ban a peer after 13 timeouts, which a header download to a single peer reaches in minutes), a closed session costs -1024, and a ban lasts 15 minutes instead of 12 hours. Only values still at Reth's default are replaced, so a `[peers]` section in `reth.toml` wins.

The fetch client of the engine's and the driver's downloads (`EtcNetwork::fetch_client`) excuses an empty bodies answer (`ExcuseEmpty`): the bodies downloader asks every peer, and an honest peer that lacks a fork's bodies would otherwise be penalised until banned. Past 32 empty answers from one peer in a minute, each further one is held back a second, still excused, so the downloader does not spin on that peer. Every other report goes through.

## The problem

Ethereum Classic has no finality, and Reth has no notion of work:

* An FCU names a head and the engine makes it canonical if it is valid, without comparing total difficulty. With a zero finalized hash and a head far ahead, the tree takes the head as an optimistic backfill target and runs the staged pipeline to it. Catch-up relies on that fallback and on the driver re-sending the update as the pipeline advances ([`UPSTREAM_SHIMS.md`](../UPSTREAM_SHIMS.md#1-make-the-backfill-target-policy-a-treeconfig-option), item 1).
* A running pipeline cannot be cancelled from outside. Once it starts towards a chain, the node follows that chain, unwinding the honest one if the new chain forks below it.

So an attacker would need no real work: fork thousands of blocks back, lower the difficulty with large timestamp gaps (from Atlantis on, each block 900 s or more after its parent multiplies it by about 0.952), mine a chain with the work of a few honest blocks, announce a TD of "local plus one", and the pipeline would adopt it. The driver therefore proves the work behind a chain before it names anything, and the backfill proves it again, with the head frozen, before it writes anything. The proof is the headers: download them down to a block the node already trusts, check each against its parent, add up the difficulties, verify the seals.

## The principle

**A number chosen by a peer never selects an Etchash epoch, and nothing a peer sends reaches the disk before it is linked to the local chain and its seals are verified.**

A header's number picks the epoch cache its seal check builds, so a seal is checked only for a header whose number is fixed by linkage to a trusted header. The claimed head and TD only help choose a peer. The walk starts at a header whose number the driver fixed (`local + CHUNK`), goes down to the local chain with seal-free rules, and the seals come last. The driver advances in chunks of at most `CHUNK` (100,000) headers anchored to the local chain, lowest first, each header crossing the network once. A chunk's headers are kept in memory, so nothing needs cleaning up when a claim fails.

## Far and near

Reth's engine starts a backfill only when the missing parent of the block it downloaded for an FCU is more than `backfill_run_threshold` above its canonical tip; for anything closer it downloads and executes blocks live, without comparing total difficulty. Retc owns that number: `etc_engine::BACKFILL_THRESHOLD` is 1,024, Reth's maximum, set after the configuration is read so that `--engine.backfill-threshold` cannot change it, and shared with the block import and the driver's `MAX_ANCESTORS`.

**Far** is `head.number > local.number + threshold + 1`, exactly the heads the engine backfills to; **near** is everything else, including heads below the local head. A near head is connected with full blocks and `new_payload`, or weighed by a walk when its parent is unknown (`chain::resolve_near`); a far head is weighed chunk by chunk (`chain::resolve_far`), and one FCU per chunk names the chunk's tip. A chunk must itself be far, so it is never smaller than `threshold + 2`.

## One chunk

```mermaid
sequenceDiagram
    participant D as Driver
    participant R as Resolution task
    participant P as Claimant and peers
    participant S as Chunk slot
    participant E as Reth engine tree
    participant B as EtcBackfill task
    participant L as Reth pipeline
    D->>R: resolve_sync, far claim
    R->>P: header of the claimed head, by hash (the claimant only)
    R->>P: probe, header at local plus CHUNK
    Note over R: the number of the target is checked here
    R->>P: common-ancestor search, headers by number (a few probes)
    loop batches of WALK_BATCH headers
        R->>P: headers by number, falling
        R->>R: structural rules, canonical hash of each header
    end
    Note over R: attached to the local chain, nothing on disk
    R->>R: weigh, work against the local head
    R->>R: seals, lowest first, in slices of SEAL_SLICE
    R->>R: anchor, trim and cover, build the Chunk
    R->>P: comparison, header at the tip's number (the other claimants, at most 8, 10 s)
    opt a claimant shows another header there
        R->>R: the same resolution of its claim, the heavier chunk kept
    end
    R-->>D: Resolved with the chunk
    D->>S: offer_chunk (driver end)
    D->>E: one FCU naming the chunk tip
    E-->>D: SYNCING
    E->>B: BackfillAction Start
    B->>S: begin on Start, take_chunk (backfill end)
    B->>B: plan with the head frozen
    opt fork below the database tip
        B->>L: fork mark, then unwind to the attachment
    end
    loop sub-chunks of WRITE_CHUNK
        B->>B: write_headers
        B->>L: run_until Finish
        B->>B: index total difficulties
    end
    B-->>D: finish: verdict Reached, then flag down
    B-->>E: Finished Continue
    D->>E: FCU naming the chunk tip
    E-->>D: VALID, target cleared
    Note over D: the claim is still unknown and heavier: on_verdict resolves it at once for the next chunk
```

### 1. The intermediate target (`chain::resolve_far`)

The claimed head's header is fetched by hash from the claimant only (`ChainProbe::header_by_hash`), so the claimant is never blamed for another peer's answer. A head dated past the allowed drift (`ALLOWED_FUTURE_BLOCK_TIME_SECONDS`, 15 s) stands for its newest ancestor that is not: that prefix is synced now and the claim resolved again once the clock has caught up (`valid_prefix`). The walk back costs at most `FUTURE_HEAD_MARGIN` (60) requests; a head dated later, or with nothing new below the clock, is refused as transient and rests without report, since an honest miner's clock can be ahead.

The target `T` is the claimed head when it is within one chunk of the local head, else the claimant's header at `local.number + chunk`, or, with the built-in checkpoint in force, at the highest trusted block within `local.number + min_chunk ..= local.number + chunk` (so that linkage fixes the whole chunk and its seals are skipped, see "Seals"), asked of the claimant and checked only for its number. A server answers by canonical number, so the header may not be an ancestor of the head: it is a hint, and linkage is the proof. Asking the claimant rather than any peer is what tests a heavier fork only the claimant has. An answer no honest peer gives is `Misleading` and reported; a timeout or "cannot serve" is a refusal without report.

### 2. The common-ancestor search (`chain::find_ancestor`)

Far path only. The walk can attach by itself at the local head or at the block `FORK_VERIFY_DEPTH` below it. When the claimant's chain leaves the local one deeper than that (for example, the node sits on chunks of a cheap chain and the honest chain forks below them), the search finds where. It asks the claimant for headers by number and compares each with the local canonical block: at the head (the common case, one probe), at `local - FORK_VERIFY_DEPTH`, at `local - MAX_FORK_DEPTH` (500,000; if the chain differs there too the fork is refused as `ForkTooDeep`), and otherwise bisects between the last two, about 22 probes at most. On `ForkTooDeep` the driver warns once that the node must be rewound below the fork, and the claim, its head and the peer rest for an hour.

**The answers are hints.** Every number asked comes from the local head and the two depths, never from the peer, and the floor the walk uses is the local header read from the database. A claimant that answers inconsistently costs the search and a walk to that floor, with no seal checked and nothing handed over. When the chain linked to `T` does not pass through the block the claimant showed, the claimant served a chain other than the one it described: that is `DeepWalkFailed { misled: true }`, the peer is reported and loses the deep walk for the session.

The whole search is bounded by `SEARCH_TIMEOUT` (120 s), so a peer that answers every probe just inside its timeout cannot hold the single resolution slot. `MAX_FORK_DEPTH` bounds the walk's memory and what a lying claimant can make the node download.

### 3. The walk (`chain::collect`)

From `T` down to the local chain, with Reth's `ReverseHeadersDownloader` configured for small buffers (about 64,000 unvalidated headers instead of about 200,000) and two adapters: `WorkRules` (the seal-free header rules: extra data size first, then parent link, number, timestamp, gas limit and difficulty formula) and `Unpenalised` (it never reports a peer, because an honest peer answers a request by number with its own canonical header while a fork is walked). Once another chain answers, the rest of the walk is asked of the claimant alone (`ChainProbe::headers_of`), and of any peer again once the claimant's session is gone. Headers are held in memory. Each leg is one downloader whose floor is a block it asks nothing below:

* the local head (an extension attaches here);
* the canonical block `FORK_VERIFY_DEPTH` (90,000, about two weeks of blocks) below it, which bounds what a peer can make the node download to rank one claim;
* the common ancestor the search found (far claims only), read from the local database.

Per batch, one blocking task reads the canonical hash of every header at or below the local head; the first canonical one is the attachment. The first header of every leg is also held to the parent rules against the header above it, which the downloader does not check across streams.

At most `chunk + max(FORK_VERIFY_DEPTH, distance to the ancestor)` headers are held: 190,000 without an ancestor (about 155 MB), 600,000 at most (about 485 MB); the sizes hold because `WorkRules` caps `extra_data` at 32 bytes before a header is queued. Every wait for a batch is bounded by `WALK_STALL` (60 s), because the downloader retries a missing response for ever, and the rate must stay above `WALK_MIN_RATE` (200 headers a second) in every `WALK_RATE_WINDOW` (60 s) after the first. A claimant can therefore make the node walk up to 600,000 linked headers without proof of work and hold the resolution for up to about 51 minutes, only by serving at the floor rate throughout; a peer that drips headers is cut off within one or two minutes. A fork that attaches below every floor is refused.

### 4. Weigh (`chain::weigh`)

Before any seal: the attachment's TD plus the work of the held headers must beat the local head, read now. Nothing can bound the claim before the walk, because a fork that left the local chain long ago can be legitimately far heavier with its head one block above. When `T` is the claimed head, the chunk must also reach the claimed TD; a shortfall is provably the claimant's (the headers hash-link to the head it named) and is `Overclaimed`. For an intermediate target the claim is a hint, since an extension is heavier than the local head by construction and the final chunk tests the claim. A TD that is not indexed decides nothing.

### 5. Seals (`chain::seal_chunk`)

Only now, with every number fixed by linkage, the seals are verified with the real consensus (so `SealCheckPolicy` applies): the lowest header alone first, so a chunk forged without work costs one seal; then ascending slices of `SEAL_SLICE` (4,096) over the blocking pool, so caches are built one epoch at a time. With the built-in checkpoint in force, the headers at or below the highest trusted block the walk holds are not sealed (`trusted_len`): linkage fixes their hashes to that block's, so their seals add nothing, and the lowest header above them is still sealed alone first. Only blocks shipped in the binary vouch (the checkpoint, its ladder and the chain spec's pins); a block named with `--required-block-hashes` never does, so a hash from a third party cannot make the node skip seals. With `--etc.no-checkpoint`, `RETC_NO_CHECKPOINT=1` or a chain without a checkpoint, every seal is verified. This is the only seal check of a far-synced header: the backfill writes the headers itself, so Reth's Headers stage verifies nothing.

### 6. Anchor (`chain::anchor_chunk`)

One blocking task builds the `Chunk` against the local chain as it is now. The attachment must still be canonical; headers the local chain gained meanwhile are dropped. The backfill sees only the database while the engine holds recent blocks in memory, so when the attachment is above the database tip, the local headers between are put below the chunk (up to `COVER_CAP`). `link::Chunk` is not `Clone` and its constructor is called only from `anchor_chunk`, so a chunk in the slot has been sealed, or fixed by a required block, as a type invariant.

### 7. Comparing the claimants (`driver/rivals.rs`)

Before a verified chunk leaves the resolution task, its tip is compared with the chains of up to `MAX_RIVALS` (8) other eligible claimants, trusted peers first and the others in an order a peer cannot predict. Each is asked for its header at the tip's number, a number the driver fixed, concurrently within `COMPARE_TIMEOUT` (10 s). Answers are compared by hash only: no seal is checked and nothing is kept. A rival that shows another header has its own claim resolved by the same routine, and the chunk whose tip wins `is_better_head` is kept. The loser rests without report, since its work is real; a rival whose resolution fails pays as a picked claimant would and is not asked again about that claim. Only the first dissenter is resolved, within twice the first resolution's time plus `DISSENT_GRACE`, so at most two walks and two chunks are in memory per chunk.

It needs one honest peer among those asked, with the honest chain as tall as the tip. It does not help a fully eclipsed node, nor against a cheap chain taller than the honest one (see "Limits and accepted risks").

### How a resolution ends

Blame follows what is attributable. The walk starts undirected (the fetch client asks any peer) and turns to the claimant when another chain answers, so a walk that fails for missing or slow headers is the claim's, not provably the claimant's: the claimant rests for the usual five minutes. Attributable to the claimant are what it said to a request aimed at it (`Misleading`), a chain holding a block a required block excludes (`Excluded`), a claim its own hash-linked chain contradicts (`Overclaimed`), a deep fork it chose whose chain fails the rules (`DeepWalkFailed`) and a header that fails its seal (`Invalid`); these cost reputation, removal as a source or a longer rest. A failure time fixes (a future timestamp) or that is the node's own (TD not indexed, a task died) blames nobody. The cases are in `driver/catch_up.rs`.

### Hand-over and the FCU (`Driver::on_head_resolved`)

A chunk that holds a block a backfill run unwound on in this process (`Condemned`) is refused first: the claimant is dropped as a source and the claim and tip cool down, with nothing cached or reported, since the pipeline's bad block is not always one. `Driver::follow` holds the proof to the local head once more and offers the chunk in the link's slot. A far target without a chunk is never named (the engine would start a backfill that finds nothing); a target that is no longer far is named without one and the engine downloads it live. While the engine answers `SYNCING` the FCU is re-sent every tick through `reconfirm_target`, which holds it to the local head as it is then.

Reth's tracker forgets its sync target when it answers `VALID` for another block, so after any such answer, while the chunk waits in the slot, the driver names the tip again.

Every path that gives the target up drops the chunk, every new target drops a chunk that is not its own, and `drop_orphan_chunk` is the safety net. When the backfill reaches the tip, the engine answers `VALID` to the update the verdict sends, the target is cleared and the claim is resolved again in the same handler: that is how the next chunk starts.

## The backfill

`EtcBackfill` has no constructor without a link and no pass-through to Reth's own backfill, so the ETC checks cannot be bypassed by building it another way. On `Start(Sync(tip))` a blocking task owns the pipeline. The engine freezes the head while it runs, so the plan's comparison holds for the whole run. The target is fixed at the start; `UpdateTarget` and `UpdateFinalized` are ignored. The link's active flag goes up on `Start` and down only through `ActiveRun::finish`, after the verdict is published.

1. **Resume first.** Whatever the target: finish an interrupted pipeline unwind, run `recover_fork` (below), then finish a Headers checkpoint above Finish (a sub-chunk whose headers were written and whose stages did not all run). If that meets an invalid block the node rests where the sub-chunk began; the target is blamed only when that sub-chunk belongs to the chunk in the slot, which is never the case after a restart.
2. **Take the chunk** for the target's tip. None, or one for another tip, is `NoChunk` and touches nothing.
3. **Plan, with the head frozen, writing nothing.** The attachment is the highest database block whose child header the chunk holds. TD is recomputed from the database, the chunk must beat the local head through the `LocalChain` handle the driver registered (which includes the engine's in-memory blocks), and linkage is checked again.
4. **Sub-chunks** of `WRITE_CHUNK` (100,000), so that Reth's Headers stage, which checkpoints only when its whole gap is downloaded, commits every few minutes and a restart loses at most one. Each sub-chunk writes the headers (so the Headers stage downloads nothing), runs the pipeline to Finish, then stores the TD of every block. Reth's Merkle stage checks the state root of a range's last block only, so a block whose root must be checked is a sub-chunk of its own (`Plan::alone`): a fork's blocks up to the one that beats the old head (the window), and the last `VERIFIED_TAIL` (128) blocks of every chunk, unless a required block at or above the chunk's tip pins it.
5. **A fork never rests below the first block that beats the old head**, so the node never rests on a prefix of a lighter fork: a bulk first sub-chunk ends at or after it, and a failure or stall in the window brings the node back to the attachment (`Plan::floor`).
6. **A run that cannot pass a block ends its chunk below it.** On a bad block the pipeline unwinds to the failing stage's checkpoint and names the block; the run writes the headers up to the block's parent again, from memory, and runs the pipeline to it once, which verifies the parent as far as the pipeline verifies any sub-chunk tip. That pass needs the bodies of the stretch again. In a sub-chunk of one block the node rests on its parent directly. On a stall the chunk ends at the last block whose body was stored. Neither applies below the block that beats the old head (`may_end_at`); otherwise the node rests on Finish. A second bad block in the same run ends it on Finish, naming the lower one.
7. **End:** the verdict is published, the active flag goes down, the result goes to the engine, in that order. A run that declines before the database is touched ends with `NoProgress { block_number: None }`, so the engine marks nothing invalid. An error is returned only for a failure after the database was written to, because `Finished(Err)` is fatal to the node.

**Writing the headers** does what Reth's `HeaderStage::write_headers` does, in an order that makes a crash at any point harmless: prune the static-file headers above the checkpoint (what a crash between the static-file and database commits leaves), append the headers to the static files, the hash-to-number index (through an ETL collector) and the checkpoint in one provider, then commit. Static files commit first and the database last, so the index and checkpoint appear together and the checkpoint is never visible before the static files.

### The fork mark and the crash window

Unwinding to the attachment leaves the node on a chain with less work until the run passes the old head. The window recovers by itself through the fork mark (the base, the hash of the fork's first block, and the block that beats the old head), a record in Reth's `Metadata` table written before the unwind it protects and deleted when the fork has won or lost. It is the only persistent state of a far sync: the driver asks the claimant where chunks attach rather than remembering it.

* A bad block or a stall in the window ends the chunk below it when that is at or past `beats_at`, under the same mark; otherwise the backfill rolls back to the attachment.
* After a crash, the startup (`EtcBackfill::recover`, called by Reth before anything reads the head) unwinds a node resting on a prefix of the fork back to the base, an ancestor of both chains, and keeps the mark so that a chunk of the same fork resumes under it. The fork is written again only by a run whose chunk starts with the mark's first block, verified and heavier than the head by then. When Reth's launch has its own recovery to run first, the next run's `recover_fork` does the same.
* A mark that protects nothing (the node is at or past `beats_at`, or off the fork) is deleted.
* A crash or shutdown after the run passed `beats_at` never leaves a chain lighter than the one the node had.

**An unreadable mark is never treated as "no mark" and never deleted by the node**, since it is the only record that a fork's unwind was interrupted. It fails the launch with a message that names `retc fork-mark clear`.

Pruned nodes cannot unwind below their pruned range: the unwind is refused before anything is recorded (`UnwindRefused`), the claim, head and peer rest for an hour without blame, and the driver tells the operator once that following that fork needs a resync or an unpruned node. How deep a chunk may fork is the driver's decision (`MAX_FORK_DEPTH`), not the backfill's.

### Clearing an unreadable fork mark

When the node refuses to start because the fork mark is unreadable (`ForkMarkError`), this is the way out. Apart from the last command these are Reth's `db` and `stage` subcommands.

**Do not use `retc db clear mdbx Metadata`.** It empties the whole table, which also holds Reth's `storage_settings` (without it a v2 datadir is read as v1 and corrupted), `pipeline_unwind` (an interrupted unwind, which may be present exactly when the mark is unreadable) and the partial-trie markers.

A mark that reaches `fork-mark clear` has another version or the wrong length, so **its base is unknown**: do not take a base from its bytes.

With the node stopped (`fork-mark clear` fails while a node holds the datadir lock):

1. `UnknownVersion`: start the version of the node that wrote it. It settles the mark itself.
2. Find where the node rests: `retc db --datadir D stage-checkpoints get` (`Finish`) and `retc db --datadir D get static-file headers <Finish>`. Compare that hash with a trusted reference for the same number. If it matches, go to 4.
3. If it differs, the node rests on a fork prefix that may be lighter. Find the highest block whose hash matches the reference and roll back to it: `retc stage unwind --datadir D to-block <n>`. When in doubt, go lower: the node downloads again what it removes.
4. `retc fork-mark --datadir D clear` (`-f` skips the confirmation). It refuses a mark this build can read.
5. Start the node.

The order matters: a crash between 3 and 4 leaves the mark, and the node still refuses. Once the mark is gone, a node resting on a prefix of a fork that never beat the head it replaced keeps that lighter chain (invariant I1 is lost for that fork), which is why the command is explicit and asks before it deletes.

### Stalled runs

Every pipeline run of the backfill goes through a watchdog (`run_watched`) that drops the run when no stage checkpoint moved for `BACKFILL_STALL` (300 s, shorter than the driver's `SYNC_TARGET_STALL` so that the verdict finds the target still set). Reth's bodies downloader asks for a missing body for ever, so without it a source that serves the headers and withholds one body would hold the run, and the engine, indefinitely.

* **The drop is safe.** Reth's pipeline awaits only in a stage's `execute_ready`, before it opens the read-write provider in which the stage executes and commits, so at the await nothing is half written.
* **Where the node rests.** When the Bodies stage had stored blocks above Finish that the first-chunk rule allows, the headers above them are removed and the pipeline runs to the last of them (`drop_above`); no body is requested in that pass. Otherwise `give_up_run` unwinds every stage to Finish; below the block that beats the old head the node goes on down to the attachment and the fork mark is deleted. Nothing is marked invalid, and the engine continues from where the node rests.
* **The bodies downloader** runs on its own task, which the drop does not reach. `reset_bodies` hands the Bodies stage a range with no header, which makes the downloader drop its requests and buffer, and the stage's unwind discards responses already sent until none came for `DRAIN_SETTLE`.
* **Verdict `Stalled`:** the claim, head and peer rest for an hour, even if the source left before the verdict (`SyncState::cleared`). The head's cooldown holds only for the peers that stalled on it (`SyncState::stalled_by`), so another peer claiming the same head is tried at once. The peer is not reported: a body that does not come proves nothing.

A body that matches its header and breaks a block rule is a different case: it is stored, and the Execution stage reports the block (see "Where a block rule is checked").

### Verdicts

The backfill sends a `Verdict` through `ActiveRun::finish` **before** it returns `Finished`, and the driver handles verdicts first in every loop turn, so the target is cleared and its claim cooled before the next tick would re-send the FCU. Blame follows the resolution rule: an invalid block met by the pipeline (`Unwound`) and a chunk that holds an excluded block (`RequiredBlock`) blame the peer; declines for the node's own reasons (`NoChunk`, `Unattached`, `Lighter`, `LocalUnknown`, `Inconsistent`, `Io`), `UnwindRefused`, `Stalled` and a conflict in the local chain's part of the chunk (`RequiredBlockLocal`) do not. `Reached` sends the FCU at once and resolves the next chunk; `RolledBack` clears the target and nothing else. After `Unwound` and `Stalled` the driver reads where the node rests from the provider. `Unwound` records its bad block (`Condemned::condemn`, by hash) whatever its target.

`RolledBack` happens only when this run's `recover_fork` unwound the node to the base while the chunk was anchored above it. Another one needs the database back on the fork prefix, so there is at most one extra resolution per real rollback.

A verdict carries no run id, since the engine starts runs: a header hash fixes everything below it, so a verdict about a tip is about the same chain on every attempt. A lagging verdict channel gives the target up.

## Keeping the sync going

* **Re-send.** `Driver::catch_up` sends the target's FCU first on every tick, after `reconfirm_target` held the target's verified TD to the local head again; a target that no longer beats it is given up without blame.
* **Chunk pacing.** A `Reached` answered `VALID` starts the next resolution in the verdict handler. Other verdicts keep their cooldowns and wait for the tick.
* **One owner for memory.** A resolution starts only when none is in flight, no backfill is active and the slot is empty, so at most one of: a walk in flight, a chunk in the slot, a chunk in a backfill.
* **Stall expiry.** The target is given up when no component of the sync progress (best block, each stage checkpoint, the backfill's counter) increased for `SYNC_TARGET_STALL` (600 s). The components are tracked separately because the stages run one after the other over a batch, so a long chunk is not mistaken for a stall; the counter covers the unwind and the writes between pipeline runs.
* **Cooldowns outlive the session**: they are keyed by peer id and expire by time.
* **Candidate choice.** The highest claimed TD comes first, which a liar controls, so after a resolution that produced no target the next candidate is chosen at random among the eligible ones, alternating with the best. This is probabilistic; what keeps the honest chain reachable when the pick keeps missing it is the common-ancestor search. A trusted peer (`--trusted-peers`) is preferred when eligible and held to every rule.

```mermaid
stateDiagram-v2
    [*] --> NoTarget
    NoTarget --> Resolving: a peer claims more TD for an unknown head
    Resolving --> NoTarget: refused or not heavier, claim and peer cool down
    Resolving --> NoTarget: deferred, TD not indexed, hash cools down
    Resolving --> NoTarget: busy or no chunk can be handed over
    Resolving --> Targeted: chunk proven and sealed, one update sent
    Targeted --> Targeted: SYNCING, update re-sent every tick
    Targeted --> Backfilling: the engine starts the backfill, the chunk is taken
    Backfilling --> Reached: verdict Reached
    Reached --> Resolving: VALID, target cleared, next chunk at once
    Reached --> NoTarget: VALID, nothing heavier left (the claim's head reached)
    Reached --> Targeted: SYNCING, the tick re-sends
    NoTarget --> Resolving: the claim is still heavier, on the tick
    Targeted --> NoTarget: verdict, no progress for 600 s, source gone, engine INVALID
    Backfilling --> NoTarget: verdict Unwound or declined
```

## Required blocks

An intermediate chunk cannot be held to the work a far chain claims (see "Limits and accepted risks"), so the node's defence against a valid chain of minimum difficulty beyond the common-ancestor search's reach ([cheap-chain.md](cheap-chain.md)) is a block known to be on the right chain. The node has **one set** of `number=hash` pairs, enforced one way everywhere, from these sources:

* the chain spec's **pins** (`EtcParams::required_block_hashes`);
* the **built-in checkpoint**, a recent block of each network in `crates/etc-chainspec/res/checkpoint/<network>.json`, refreshed by `scripts/update-checkpoint.sh` when a release is prepared (disabled by `--etc.no-checkpoint` or `RETC_NO_CHECKPOINT=1`);
* the checkpoint's **ladder**: one ancestor every 50,000 blocks down to the highest pin. It adds no trust (a chain that holds the checkpoint holds its ancestors by linkage), but with it every full chunk (`CHUNK` is twice the step) holds a required block, so a cheap chunk is declined at the first rung it crosses, and a chunk ends at a rung so that its seals need not be verified ([cheap-chain.md](cheap-chain.md#the-per-release-checkpoint)). The switch that disables the checkpoint disables the ladder;
* the operator's own pairs, Reth's `--required-block-hashes`.

Two sources that name different hashes for one number refuse to start, naming both. The set lives in `EtcConsensus` and the driver reads it from there, so there is one value.

**One treatment.**

* The **consensus** rejects a header at a required number with another hash (never for an uncle) as the first rule of `validate_header`, before any seal check. It covers Reth's engine for live blocks, the network edge and the headers downloader of `retc import`. During `retc node` the backfill writes headers itself, so there the driver holds the chunk to the set before handing it over and `backfill::plan` declines it again.
* The **driver** holds every chain, block and peer to the set earlier, with its own treatment; for it the consensus rule is a backstop. Its ancestor fetch validates without the required blocks (`EtcConsensus::without_required_blocks`), because Reth's `validate_header_range` would silently discard a whole batch for one such header; `import_connected` judges it instead.
* The **network edge** calls `validate_header`, so such a block is refused there and the peer penalised.
* Reth's `RequiredBlockFilter` is not given the set: it decides from the head number in the peer's `Status`, which `eth/66` to `eth/68` do not carry, so it would check nothing (except a pair at block 0). The driver's peer check holds peers to the set.

**The chunk rule (the hard guarantee, independent of peers).** No chain is handed to the backfill or named in an FCU whose walked headers, chunk headers, claimed head or imported blocks hold another hash at a required number. The walk checks every header it holds, so such a chain is refused before the rest is downloaded and before any seal. The peer is reported and cooled down, and **nothing is cached as invalid**, since the block is not invalid, only unwanted; the live path caches (`reject`). A fork that attaches below a required number and holds the right block passes.

**The local-chain rule.** At startup the driver compares the local canonical hash at each required number with the requirement. A difference is logged as an error saying that the database is on a chain a required block excludes. The node does not exit or unwind: discarding a chain's work is the operator's decision. The backfill declines only a chunk that carries the local excluded block itself, without blaming the peer (`RequiredBlockLocal`).

**The peer rule (a cheap pre-filter).** A peer is a sync source only when it has shown the **highest** required block at or below its head's number, with one request aimed at it. A header with another hash, or an answer no honest peer gives, makes the peer no source for the session: it is reported, disconnected and cooled down. No answer decides nothing: the peer stays connected, out of the candidates, and is asked again later.

*Why one request, for the highest block.* A chain is fixed by linkage below any of its blocks, so a peer that shows the highest required block within its head has the lower ones among its ancestors. What a peer owes is recomputed from its head number every time. Asking for every number would cost a few hundred requests per peer, and a peer that cannot serve an old header would never be asked for the checkpoint it may hold.

*Which cases disconnect.* Only those where the proof came from the peer itself, through a request aimed at it or the head it announced. Evidence from a header the walk downloaded or a chunk the backfill declined may come from any peer, so the claimant is reported and cooled down and stays connected.

What it does not do: it does not pin the chain below the first required block, and uncles are not checked against it. With the set, an initial sync is protected from the cheap chain for every chunk below the highest required number it has passed, including the case of a cheap chain taller than the honest one.

**What the pins are.** Retc chose none of them. On Classic `1,920,000` is the DAO fork block; the reason for `2,500,000` and for Mordor's `840,013` and `840,014` was not found. With the checkpoint in force they are redundant, and they are kept because they cost nothing: four constants in the one set and no extra peer request.

**Known limits.**

* **A wrong checkpoint (or operator block) takes the node off the network, not only out of sync**: every honest peer answers another hash and is reported, disconnected and cooled down. The remedy is `--etc.no-checkpoint` or fixing the flag.
* **A pin violation is not cached as an invalid hash in the far and near-head paths**, the price of one treatment for all sources.
* **`RETC_NO_CHECKPOINT` with a value that is not a boolean** makes `retc node` fail at argument parsing, while the commands without its flags (`retc import`, `retc stage`) treat it as "checkpoint on".

## Near deep forks

A near head whose parent's TD is unknown, or a fork attaching below the local head, goes through `chain::resolve_near`: the head is the walk's target (no probe), the floors are the local head and `FORK_VERIFY_DEPTH` below it, and `weigh` refuses a lighter or lying head before any seal. Then every walked header is sealed, the head's included, since Reth would otherwise buffer a disconnected block without a seal check. Nothing is anchored: the engine downloads and executes those blocks live. `resolve_sync` checks the seal of a near head within 1,032 numbers of the local head before the walk; that number is confined to the head's neighbourhood, so its epoch is one tip following builds anyway. It is the one exception to the principle, and it refuses a forged near head for the cost of one seal.

**The valid end of a walk.** The engine executes the walked blocks as side blocks and makes only the named head canonical, and its forkchoice answer does not say which block failed (the latest valid hash is zero with a proof-of-work parent). So the target keeps the walk's hashes and cumulative TDs (`Walk` in `driver/condemned.rs`, 64 bytes a block), and a task of its own (`Condemned`) records the blocks the engine judges invalid in themselves from its `InvalidBlock` events. When the target is given up as invalid and one of them belongs to the walk, the parent of the lowest one is offered for the head. The check runs on every tick before the update is re-sent, and a walked target is kept one `TICK` after an `Invalid` answer so the event can arrive. A block a run unwound on is recorded by hash only: it refuses a later chunk through it (see "Hand-over and the FCU") but gives no walk an end.

## Invariants

| # | Invariant | Where it holds |
|---|---|---|
| I1 | No chain becomes canonical unless its verified TD beats the local head | `chain::weigh`, `anchor_chunk`, `Driver::follow`, `reconfirm_target` (every re-send), `backfill::plan` (head frozen), the first-chunk rule and `rest_on`; `offer_head`; `backfill::may_end_at` |
| I2 | No seal is checked for a header whose number is not fixed by linkage to the local chain | the probe number check; `seal_chunk` runs only on linked headers |
| I3 | Nothing a peer sends is written to disk before it is linked and seal-verified, or fixed by linkage to a built-in required block; memory for unverified headers is bounded by constants | `Chunk::new` is `pub(crate)`; `max_held`; the downloader caps |
| I4 | A lighter, forged, stale or unreachable claim never makes the node exit, mutate the canonical DB, hang the pipeline, stop tip following or loop backfills; an invalid block ends a run below it or on Finish, and a later chunk through it is refused before any unwind. A cheap chain can be followed chunk by chunk, and the honest chain stays reachable when its fork point is within `MAX_FORK_DEPTH` of the local head and its head is far (see "Limits and accepted risks"). No chain holding another block at a required number is handed over or named | declines are `NoProgress { None }`; cooldowns on claim, head and peer; `Condemned` in `on_head_resolved`; required blocks in the walk, `backfill::plan`, `reconfirm_target`; source rotation; the comparison at the chunk tip; the common-ancestor search |
| I5 | A restart at any point recovers without manual intervention, except an unreadable fork mark | resume-first, `EtcBackfill::recover`, `recover_fork`; the slot is empty after a restart |
| I6 | Each header of a far sync is requested from the network once | legs continue below the lowest header held; exceptions: a chunk resolved again after `RolledBack`, a request asked again of the claimant after an answer that does not link, the claimed head, the probes and the downloader's requests in flight when the walk attaches |
| I7 | Condemning a block condemns nothing below it: the highest valid block below is offered for the head with the TD the node verified, under I1; a later chunk through a block a run unwound on is refused | `import_connected`, `give_up_invalid`, `backfill::sync` |

## What a restart loses

At most the chunk being downloaded, as with stock Reth's Headers stage, and the rest of the sub-chunk a run was writing (it stops at a sub-chunk boundary, or a shutdown drops it at an await, where everything done has committed). After a restart Reth starts an initial backfill when a stage checkpoint is below Headers: resume-first finishes any interrupted sub-chunk, then `NoChunk` (the slot is empty), and the driver resolves the claim again from the persisted head. A restart condemns no target. A node resting on a fork's prefix below the mark's `beats_at` is rolled back to the base before the provider, the network and the driver read the head. A stop during a run also loses the blocks the engine held in memory, which the run covered or replaced, and Reth logs errors trying to save them ([README](README.md#known-limitations)).

After a pipeline run, every restart begins with a launch-time backfill that does nothing in Retc (Reth's consistency check finds a mismatch on `PruneSenderRecovery`, a stage the pipeline does not contain). Forkchoice updates during it are answered `SYNCING` and the driver retries on its next tick. Reth's e2e harness sends its one update after a restart without retrying, so a test that restarts a node retries the scenario ([`UPSTREAM_SHIMS.md`](../UPSTREAM_SHIMS.md#9-e2e-harness-retry-the-restated-forkchoice-update-while-the-engine-answers-syncing), item 9).

## Limits and accepted risks

* **Fork liveness.** A heavier fork whose TD passes the local head's only after more than `CHUNK` (100,000) blocks is refused at its first chunk. It needs a difficulty handicap of more than 100,000 blocks.
* **Recovery from a cheap chain.** A chunk is heavier than the local head by construction, and only the chunk that ends at the claimed head is held to the claim, which a cheap chain claimed with its exact work passes. So a peer that claims the most can feed a node far behind a cheap chain chunk after chunk, and the honest chain then forks deeper than `FORK_VERIFY_DEPTH` once one chunk is taken. Three measures keep that recoverable:
  * the comparison at the chunk tip: one honest eligible peer among those asked keeps a cheap chunk from being handed over, while the honest chain reaches the tip's number;
  * source rotation: the next chunk is not taken from the peer that gave the last while another is eligible, and the pick among the others is random;
  * the common-ancestor search: the driver asks the claimant where its chain leaves the local one, so a far fork may attach as deep as `MAX_FORK_DEPTH` below the local head, however many cheap chunks came before.

  Without required blocks it is not closed in three cases: an honest fork deeper than `MAX_FORK_DEPTH` (the claim is refused with one warning per rest); one chunk of the attacker's that attaches up to `MAX_FORK_DEPTH` below the head, which needs real work above the fork and can push the honest chain past the maximum; and a cheap chain taller than the honest one (minimum difficulty, blocks about 9 s apart), which makes the honest head a near claim, bounded by the verify depth. A required block above the fork point, such as the per-release checkpoint, closes all three ([cheap-chain.md](cheap-chain.md#deep-forks-and-shorter-heavier-chains)).
* **The walk asks any peer until another chain answers**, then the claimant alone, so a fork walks at its claimant's pace. Since other peers can starve a walk, a failure for missing headers is the claim's and costs only the plain cooldown; only a deep walk that fails on headers hash-linked to its target costs the claimant an hour and the deep walk. A liar that showed a deep ancestor can therefore hold the resolution for up to about 50 minutes at the plain cost.
* **Bodies nobody serves.** The watchdog bounds it to one stall per claim and peer per hour, with the engine frozen meanwhile, so withholding peers with fresh ids stall the same claim once each. The watchdog also ends a run whose bodies are only very slow, which costs the claim an hour. `reset_bodies` waits a fixed time for responses on their way, so a later one is not strictly ruled out.
* **A probe lie** costs up to one `WALK_STALL` of walk, then cooldowns.
* **The rollback can repeat once.** If the node adopts a fork by other means (the engine importing it live) after `recover_fork` rolled it back, and a backfill starts before the fork's Finish has passed `beats_at`, `recover_fork` unwinds it to the base once more: a one-time regression under I1, after which the claim resolves again on the next tick.
* **The engine can forget the chunk's tip in one window**: if it finishes downloading the tip block between two updates while its tracker has forgotten the target, it executes the chunk's blocks live instead of backfilling. That costs memory and time, not correctness: the chunk was proven heavier and the engine validates each block.
* **Backfills that find no chunk** happen only in races, none peer-driven: the target expires or the source disconnects while the engine fetches the tip, the target stops beating the local head between the offer and the start, or a restart.
* **A lighter prefix after the unwind.** When the valid prefix of a fork below its bad block is lighter than the chain the node had, and the first sub-chunk already unwound that chain, the node rests on the attachment, below both (I1). It heals when a peer serves the old chain or a heavier one.
* **State roots are checked block by block only in a fork's window and in each chunk's tail.** Elsewhere Reth's Merkle stage checks each sub-chunk's last block, so a false root deeper in a chunk passes the backfill (the engine refuses it live) only under more than 128 sealed blocks built on it, which in a catch-up takes a hashrate majority. Below the last required block the tail is skipped and the next rung pins the chain instead. Each block run alone costs about 0.25 s on macOS against 3 ms in bulk (Mordor), so the tail adds about half a minute per chunk and a fork's window as much per 1,000 blocks.
* **A block invalid by its header inside a claim** (seal, difficulty, timestamp, gas limit or extra data) makes the node refuse the whole claim (`HeadInvalid`, `ChunkInvalid`, `Refused`) rather than adopt the valid headers below it. Nothing is lost: any peer that announces the valid parent takes the node there.
* **The second pass of a cut needs the bodies again**, because Reth's unwind on a bad block deletes the bodies above the failing stage's checkpoint ([item 14](../UPSTREAM_SHIMS.md#14-keep-the-validated-bodies-below-a-bad-block-on-a-pipeline-unwind)). If nobody serves them, the node rests as for a stall.
* **Bodies are stored before the block rules run**, so a body that matches its header but breaks the uncle rules is bounded by the network message size until the Execution stage refuses it. Each such body needs a sealed header inside a chunk that beats the head.
* **More than one bad block in a run.** A run cuts once: a second bad block ends the run on Finish and names the lower one, where the reference client keeps the valid prefix below the lowest. The next cycle may not recover it when the only peer is the chain's author.
* **What the pipeline reports as a bad block is not always one.** Reth turns any executor error, `DetachedHead` and `MissingStaticFileData` into a bad block, so the engine may cache a valid block, the peer is blamed and a chunk through it is refused until the record expires or the node restarts.
* **The valid end of a near walk needs the engine's event.** If the event stream dropped it, or it arrived more than a `TICK` after the answer, or the source left first, the target is given up without a valid end.
* **High-s below Homestead on the engine's downloads.** The engine's sender recovery for downloaded blocks refuses high-s at every height, so only a near sync below Homestead is affected ([item 12](../UPSTREAM_SHIMS.md#12-recover-the-senders-of-downloaded-blocks-through-the-evm-config)).
* **Full ties at a valid end.** A walk's end never wins a full tie with the head, where the reference client tosses a coin. On the live path, a side block `LiveState::inserted` forgot is tossed again when announced or fetched again.
* **Some future blocks are dropped**: a block more than 30 seconds ahead (judged afresh when announced again), a future child of a side parent that only the engine holds, and a future block whose parent is unknown (Reth's ancestor fetch would fail the clock and penalise the serving peer). A peer's claim can still bring such blocks in through catch-up once they are valid.
* **Invalid caches are in memory.** The engine's and the driver's records of invalid blocks are lost at restart, so the same claim is tried once more.

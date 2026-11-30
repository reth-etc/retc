# The cheap-chain attack on initial sync

This page describes an attack that follows from syncing upward from the local chain, and how Retc limits it. The sync itself is in [sync.md](sync.md). The behaviour is covered by the tests named below.

## The attack

A node is far behind: an initial sync from genesis, or a database restored from an old backup.

1. A peer advertises a very large total difficulty (TD) for a head far ahead.
2. It serves a chain that is valid under the consensus rules but cheap: large timestamp gaps drop the difficulty to the minimum (131,072) within a few hundred blocks, after which blocks cost almost nothing to mine. The chain forks from the real one at an old block.
3. The node syncs upward in batches. An intermediate batch cannot be held to the claimed TD (an extension of the local head is heavier than the local head by construction); only the batch that ends at the claimed head can show the claim was false.
4. A node bounds how deep a fork may attach below its head. Once the node is deeper into the cheap chain than that bound, the honest chain is a fork below the bound and is refused, even with honest peers connected.

Preconditions:

* The local chain must be lighter than the cheap chain at the fork point. A node that already holds recent honest blocks is not affected.
* The attacker needs timestamp room: timestamps cannot be in the future, so the fork point must be old enough for the cheap blocks to fit before now (about 1.2 days per 100,000 blocks at one second per block, plus the gaps that drop the difficulty).
* The attacker's claim must be chosen as the sync source, which Retc does by declared TD.

## Why Retc is exposed

Anchored chunk sync verifies no seal for a header whose number a peer chose (so a peer cannot pick Etchash epochs) and keeps no unverified header on disk. The price is that only the chunk ending at the claimed head is held to the claim, so a liar needs no real work above the honest claims. With a chunk of 100,000 headers (`link::CHUNK`) and a fork bound of 90,000 below the local head (`FORK_VERIFY_DEPTH`), a single cheap chunk would, without further measures, put the honest chain out of reach.

## What Retc does

| Measure | What it covers | Where |
|---|---|---|
| Common-ancestor search | Before the walk of a far claim, the driver asks the claimant for headers by number and compares them with the local chain: at `min(local, target - 1)` (an extension: no search), at `local - verify_depth` (within the verify depth: no search), else at `local - MAX_FORK_DEPTH` and a bisection (at most 22 probes, 120 s in all). The walk may then attach down to `MAX_FORK_DEPTH` (500,000, five chunks) below the local head. The node remembers nothing about past chunks, so the number of cheap chunks does not matter in itself. Limits are below ("Not closed") | `chain::find_ancestor`, `chain::shown_by`, `chain::collect`, `link::MAX_FORK_DEPTH`, `DriverConfig::max_fork_depth` |
| Comparison at the chunk tip | Before a verified chunk is handed over, up to 8 other eligible claimants are asked for their header at the tip's number (a number the driver fixed), within 10 s. If one differs, its claim is resolved by the same routine and the heavier verified chunk is handed over. One honest eligible peer among those asked is enough | `rivals::dissenter`, `rivals::heavier`, `Driver::rivals`, `resolve_sync` |
| Source rotation | After an intermediate chunk the peer that gave it is skipped when another is eligible, and the choice among the rest is random (trusted peers, when eligible, are preferred). Probabilistic, with no worst-case bound | `SyncState::pick`, `SyncState::avoid` |
| Claim check on the last chunk | The chunk that ends at the claimed head must carry at least the claimed TD, checked before any seal | `chain::weigh` |
| Required blocks | One set of `number=hash` pairs from the chain spec's pins, the release's checkpoint and ladder (below) and the operator's `--required-block-hashes`, enforced the same way whatever the source: the consensus rejects a header at a required number with another hash, the driver never hands over or names a chain that holds one, and a peer that shows another hash is not used as a source. Conflicting sources are a startup error. This is the trust anchor | `etc_consensus::required`, `EtcConsensus::validate_header`, `chain::excluded`, `backfill::plan`, `Driver::check_required`, `Driver::reconfirm_target`, `Driver::needed_checks`; see "Required blocks" in [sync.md](sync.md#required-blocks) |
| Per-release checkpoint and ladder | One recent block of Classic and of Mordor built into the binary, with a ladder of its ancestors every 50,000 blocks down to the chain spec's highest pin. Both are required blocks, so every rule above applies with no operator action. Refreshed for each release by `scripts/update-checkpoint.sh` from public endpoints that must agree; disabled with `--etc.no-checkpoint` or `RETC_NO_CHECKPOINT=1` | `EtcChainSpec::checkpoint`, `EtcChainSpec::params.checkpoint_ladder`, `RequiredBlocks::from_sources`; see "The per-release checkpoint" below |

### Costs and limits

* A claimant can make the node walk up to 600,000 linked headers (`chunk + MAX_FORK_DEPTH`; 190,000 without a deep ancestor) without proof of work, about 485 MB at 808 bytes per header (`size_of::<SealedHeader>()`), and hold the single resolution for up to about 51 minutes, only by serving at least 200 headers a second throughout (`WALK_MIN_RATE` per 60 s window). Each claim has its own cooldown, so forging several claims pays the walk for each.
* A claimant that showed a deep common ancestor and whose walk then failed on headers hash-linked to its target rests for an hour and loses the deep walk for its session (`DEEP_WALK_COOLDOWN`); a walk that was only starved or slow gets the plain cooldown, because the walk asks any peer.
* On a pruned node the walk and the seals are spent before the backfill answers `UnwindRefused`.
* A deep-fork refusal is warned once, and the claim, its head and the peer rest for an hour.

Tests (`crates/etc-sync/src/driver.rs` unless noted):

* Common-ancestor search: `the_honest_chain_is_adopted_after_any_number_of_honest_chunks_and_one_cheap_one`, `a_cheap_chunk_whose_claim_was_true_does_not_put_the_honest_chain_out_of_reach`, `cheap_chunks_in_a_row_are_recoverable_down_to_the_maximum_fork_depth`, `two_cheap_chunks_forking_one_block_below_the_head_are_recoverable`, `a_fork_deeper_than_the_maximum_fork_depth_is_refused_and_nothing_is_sealed_or_written`, `a_fork_within_the_verify_depth_costs_two_probes_and_no_search`, `a_claimant_that_answers_slowly_cannot_hold_the_search_for_ever`, `a_claimant_that_lies_about_the_common_ancestor_gets_nothing_handed_over`, `a_backfill_that_starts_stops_the_search`, `a_backfill_that_starts_between_two_probes_stops_the_search`.
* Required blocks: `a_far_chain_that_holds_an_excluded_block_is_refused_before_any_seal`, `the_honest_chain_that_holds_a_required_block_is_adopted_over_three_cheap_chunks`, `a_required_block_is_still_enforced_on_a_chain_that_attaches_through_a_deep_ancestor`, `the_honest_chain_is_adopted_when_the_cheap_chunk_holds_an_excluded_block`, `a_local_chain_with_an_excluded_block_still_adopts_a_fork_that_holds_the_required_one`, `an_announced_block_at_a_required_number_with_another_hash_is_not_imported`, `an_ancestor_at_a_required_number_with_another_hash_stops_the_connection`, `a_near_walk_that_holds_an_excluded_block_is_refused_before_any_seal`, `a_peer_that_shows_another_block_at_a_required_number_is_never_picked`, `an_unchecked_peer_is_checked_before_it_is_picked`, `without_required_blocks_no_peer_is_asked_for_anything`, `a_chunk_that_holds_an_excluded_block_declines_and_writes_nothing` (`backfill.rs`), and the `required_blocks_*` tests, run for each source (`driver.rs`, `consensus.rs`, `required.rs`, `etc-network/src/network.rs`, `backfill.rs`).

**Not closed**, without a required block above the fork point:

* **A fork deeper than `MAX_FORK_DEPTH`.** With an honest eligible peer among those compared at each chunk tip, cheap chunks are not handed over in the first place. A node whose compared peers are all the attacker's can still end up with the honest fork past the maximum, after six or more cheap chunks in a row or after a single deep chunk of the attacker's (the search runs for the attacker's claim too). The deep chunk needs real work: the attacker's chain must out-weigh the local chain above the fork. The deeper claim is refused, the node warns and stays on its chain until an operator acts. Test: `one_deep_chunk_of_the_attacker_puts_the_honest_chain_past_the_maximum_fork_depth`. The per-release checkpoint closes it for a fork below the checkpoint, and the operator's required blocks for a fork below any of them.
* **A cheap chain as tall as the honest one.** A cheap chain (minimum difficulty, blocks about 9 s apart) can be as tall as the honest chain, or taller, with far less work. The honest head is then at, below or just above the local head: a near claim, which the search does not serve, refused when its fork is deeper than the verify depth. Tests: `a_chain_taller_than_the_honest_one_keeps_it_out_when_the_honest_head_is_near` and `an_honest_head_just_above_the_local_head_is_near_and_refused_below_the_verify_depth` (one block past the threshold the head is far and adopted). The checkpoint and required blocks close it for a fork below the block they name.

  An order-of-magnitude estimate: after Atlantis (`crates/etc-consensus/src/difficulty.rs`: the difficulty moves by `parent / 2048 * max(1 - dt / 9, -99)`), a fork reaches the minimum difficulty in about 480 blocks spaced 900 s or more (about 5 days of timestamps), then holds it with blocks 9 s apart against about 13 s for the honest chain, so it is as tall as the honest chain once the fork is about 16 days (106,000 honest blocks) old.

A required block above the fork point closes both: the cheap chain holds another hash at that number and is never taken.

### Comparing the claimants at the chunk tip

A k-of-n quorum of peers was not adopted: honest peers differ near the tip, identities are free, and waiting for agreement would make liveness depend on peers that do not answer. The driver instead detects disagreement. When a far claim's chunk is verified (linked, weighed, sealed and anchored, still in memory), the resolution task asks the other eligible claimants (more TD claimed than the local head, not cooling, no required block owed, another head than the claimant's; at most `MAX_RIVALS`, 8, trusted peers first and the others in an unpredictable order) for their header at the tip's number, concurrently, within `COMPARE_TIMEOUT` (10 s). Answers are compared by hash only: no seal is checked and nothing is kept, so the seal and disk rules are untouched.

If one shows another header, its claim is resolved once by the same routine, and the chunk whose tip is heavier (`is_better_head`) is handed over; against a cheap chain that is the honest chunk, which carries more work at the same height. The losing claim and its peer rest for five minutes without report, since its work is real. A peer that does not answer in time is ignored, as is a dissenter whose chunk is lighter. A dissenter whose resolution fails, or takes longer than twice the first's time plus 30 s (`rivals::budget`), pays as a picked claimant would and is not asked again about that claim. One round per chunk: at most eight requests and one bounded second resolution.

It needs one honest eligible peer among those asked whose chain reaches the tip's number. It does not cover a fully eclipsed node (the checkpoint and required blocks remain the defence there), honest peers left out of the eight, a cheap chain taller than the honest one (see "Not closed"), or a dissenter whose second resolution fails for another reason, in which case the first chunk is handed over.

Tests (`crates/etc-sync/src/driver/tests/rivals.rs`, a network where each peer serves its own chain): `a_lone_liars_cheap_chunk_is_overtaken_because_one_honest_peer_disagrees` (and its control, `without_the_honest_peer_the_liars_cheap_chunk_is_handed_over`), `a_round_with_no_dissent_costs_no_second_walk_and_at_most_its_bound`, `a_dissenter_whose_chain_is_lighter_does_not_block_the_hand_over`, `a_dissenter_whose_walk_is_slow_pays_for_it_and_is_not_compared_with_the_claim_again`.

### The per-release checkpoint

The checkpoint is a required block that every release brings: the lowest head of several independent public endpoints minus 50,000 blocks (about a week, well beyond the reorganisations of several thousand blocks ETC has seen), rounded down to a multiple of 1,000, written only when every endpoint that answers (at least two) gives the same hash.

**The ladder.** Below the checkpoint the release brings one ancestor every 50,000 blocks, down to the highest block the chain spec pins (Classic's `2,500,000`, Mordor's `840,014`); Classic carries 463 rungs and Mordor 329. The rungs are required blocks like the checkpoint, with the same enforcement and the same switch, and the same startup error when `--required-block-hashes` names another hash at a rung's number. They add no trust: every rung is a block the checkpoint already fixes by linkage, made visible to the rules that look at one header by number. Each rung is fetched from the same endpoints under the same agreement rule. Because the step is shorter than a chunk, every full chunk below the checkpoint holds a rung, so a cheap chain that forked below a rung is declined at the first rung it crosses (`backfill::plan`, and the walk before it). The node can therefore be carried along a cheap chain for at most about one step past the fork, well inside the common-ancestor search's reach, and recovers by the ordinary search.

**The seals it saves.** A header at or below the checkpoint, a rung or a pin is fixed by it, so with the checkpoint in force the far sync and the near walk do not verify the seals of those headers, and a far chunk below the checkpoint ends at a rung. Only these built-in blocks vouch, never one named with `--required-block-hashes`. `--etc.no-checkpoint` and `RETC_NO_CHECKPOINT=1` verify every seal.

**What it closes.** A cheap chain that forks below the checkpoint holds another hash at a required number, so every chain, claim, chunk or block that holds the wrong block there is refused, with no operator action. For such a fork:

* a cheap chain as tall as the honest one, or taller, cannot carry the node past the checkpoint, and the honest head is then far from the node's, so it goes through the common-ancestor search;
* the attacker's chunk is declined, without blaming the peer, as soon as it holds the wrong block at a rung or at the checkpoint.

**What it does not close.**

* A fork above the checkpoint: the last 50,000 blocks plus the age of the release. A release cut without a checkpoint for a network (its file says `null` because no two endpoints agreed) protects nothing on that network. When a claimed head that came to a sync target is more than `STALE_CHECKPOINT_DISTANCE` (90,000 blocks) above the highest required block while the built-in checkpoint is in force, `Driver::note_claimed_head` logs one warning that the checkpoint is old and that a newer release or a recent `--required-block-hashes` pair protects the initial sync; it repeats only after a further `STALE_CHECKPOINT_STEP` (500,000 blocks). It is a log line only; nothing is decided on it (`driver/stale.rs`).
* A final chunk shorter than the step, between two rungs, can still be taken from a cheap chain: at most one step of blocks. Below the highest pin nothing is pinned, and a custom genesis has no checkpoint or ladder.
* A database already on a cheap chain past the checkpoint (a node that synced without it) is reported, not unwound (the local-chain rule in [sync.md](sync.md#required-blocks)).
* A wrong checkpoint takes the node off the network: every honest peer shows another hash and is reported, disconnected and cooled down. The remedy is `--etc.no-checkpoint` (see "Known limits" in [sync.md](sync.md#required-blocks)).

**What trust it adds.** The node trusts the release it runs for one block per network, as it already trusts it for the chain spec's pins. The operator can disable the checkpoint (`--etc.no-checkpoint` or `RETC_NO_CHECKPOINT=1`, for example to follow a chain that does not hold it) and supply their own required blocks; the same number with another hash is a startup error that says so. A custom genesis file has no checkpoint, whatever its chain id.

**Precedent.** ECIP-1100 advises "the operator including a checkpoint value" for nodes starting out.

**Refresh.** `scripts/update-checkpoint.sh <classic|mordor>` rewrites `crates/etc-chainspec/res/checkpoint/<network>.json` (the checkpoint, and under `"ladder"` the rungs in ascending order, each `{ "number": ..., "hash": ... }`) when the new number is higher; every block must be answered by at least two endpoints with the same hash, or nothing is written. When the number is not higher, the script only completes the ladder after checking that the endpoints still give the file's hash for the checkpoint; `RETC_CHECKPOINT_LADDER_ONLY=1` forces that mode. The chainspec tests read the highest pins and the step from the script and fail when an embedded ladder is incomplete. The `update-checkpoint` workflow (`.github/workflows/update-checkpoint.yml`, run by hand) runs the script for both networks, runs the chainspec tests and opens a pull request; merging it is the first step of a release.

### Deep forks and shorter, heavier chains

The driver follows a heavier chain whatever its height, within the fork bound:

* a far head (above the local head by more than the backfill threshold): the search places the fork down to 500,000 blocks below the local head, verified by linkage;
* a near head: 90,000 blocks (`FORK_VERIFY_DEPTH`);
* past the bound the claim is refused and rests (an hour for a deep fork) rather than the peer being disconnected in a loop.

Retc does not recover by itself from a fork deeper than its bound, and does not follow a heavier chain whose head is near but whose fork is deeper than 90,000 blocks. The remedy is the operator: required blocks beforehand, rewinding or resyncing afterwards. The rewind procedure has not been verified end to end.

ECBP-1100 (MESS) would not help: it is enabled only once the node is synced, and its activation window on mainnet ends at block 19,250,000. Handshake checks (network id, genesis, fork id) cover the fork schedule, not the chain's content.

#### What Retc does with a fork deeper than the maximum

When the search finds that a far claimant's chain leaves the local one deeper than `MAX_FORK_DEPTH` (`Far::ForkTooDeep`), `Driver::follow` (`crates/etc-sync/src/driver/catch_up.rs`):

* logs one warning naming the peer and the head and telling the operator to rewind the node below the fork point;
* rests the claim, the head and the peer for an hour (`UNWIND_REFUSED_COOLDOWN`), since the fork stays as deep while the local head does not move;
* does not report, remove or disconnect the peer: while it rests it is not picked as a source, its announced blocks are still imported, and after the hour the search is repeated. Another peer claiming the same head is skipped while the head rests.

A claimant that showed a common ancestor and then served a chain that does not pass through it is treated as misleading (`Far::DeepWalkFailed { misled: true }`): it is reported and removed as a source, the claim cools down for 5 minutes, and the peer rests for an hour (`DEEP_WALK_COOLDOWN`) and loses the deep walk for its session.

## Options considered for Retc

| Option | Closes | Cost | Decision |
|---|---|---|---|
| Common-ancestor search by number against the claimant, bounded by `MAX_FORK_DEPTH` | The attack while the fork is within 500,000 blocks of the local head and the honest head is far, with no external trust and nothing persisted | Up to 22 probes per far claim, and a walk of up to 600,000 headers (about 485 MB) without proof of work, once per cooldown of a claim that needs it | Adopted |
| Follow a heavier near head past the verify depth | A cheap chain as tall as the honest one | The near path would need the far path's walk and memory for heads the engine downloads itself | Not done; closed below a required block or the checkpoint |
| Required blocks from the operator | The attack below each required block, with or without honest peers | The operator must supply a recent hash | Adopted |
| Compare competing claimants at the chunk tip | The attack while one honest eligible peer is among those asked and its chain reaches the tip's number, with no external trust | One round of at most 8 requests within 10 s per chunk, plus a second walk and chunk when a header differs | Adopted |
| Per-release checkpoint: one recent block per network, refreshed for each release from several endpoints that must agree | The attack below the checkpoint for every node, including a cheap chain as tall as the honest one, with no operator action | A refresh per release; protects less as the release ages; trust in whoever cuts the release | Adopted |
| A minimum total difficulty per release: a `(number, TD)` floor the local chain must meet at that height | The attack for every node, with no trusted hash | A refresh per release; the check is possible only once the node reaches the height, after chunks were written, so it needs a defined unwind | Not implemented |
| A header presync (hold the whole chain to a minimum work before committing any chunk) | Nothing by itself: without seal checks the work can be fabricated | Headers downloaded twice | Rejected |
| Recovery points: record where the last two runs attached and let a far fork attach as deep as the lowest | One or two cheap chunks in a row | A persisted record; misses two cheap chunks of which the first forks below the then-local head | Not used: the common-ancestor search covers it |
| `CHUNK <= FORK_VERIFY_DEPTH / 2` | Only the single-chunk case, which the search covers too | Twice the backfill runs | Rejected |

The ancestor the search finds is only a hint for the walk's lowest floor: the walk re-reads the local header at that number and proves the chain by linkage, so a claimant that lies in the search costs the probes and a refused walk, with no seal checked and nothing handed over.

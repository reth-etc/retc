# Retc

Ethereum Classic (mainnet and Mordor) on unmodified upstream [Reth](https://github.com/paradigmxyz/reth).

Reth has no runtime plugin system; it is an SDK. This repository is a Cargo workspace that depends on upstream Reth crates and builds one binary, `retc`, the way op-reth, reth-gnosis and bsc-reth do. Nothing in Reth is patched. The proof-of-work driver that takes the place of the consensus layer runs inside that binary; there is no separate consensus process.

Most of the node is Reth. Counting non-test lines with [cargo-warloc](https://crates.io/crates/cargo-warloc), Retc is about 17,100 lines, while the `retc` binary links about 210,000 more from 106 Reth crates (networking, storage, the staged sync pipeline, the engine, the transaction pool and RPC) and about 120,000 from the revm and alloy libraries Reth is built on. About 7,400 of Retc's lines are the sync driver; the rest are the chain specs, Etchash and proof-of-work consensus, the Ethereum Classic execution rules, mining and the wiring.

Retc is larger than the ETC plugins for other Ethereum clients, which add one to two thousand lines to their host, because those hosts still ship the proof-of-work paths a plugin builds on and Reth does not: it has no proof-of-work sync, no mining and no Ethereum Classic consensus or fork rules, and it expects a consensus layer to drive it. A plugin also depends on its host keeping those paths alive after the host's own network stopped needing them. Retc carries the whole proof-of-work stack in one place (the sync driver, Etchash, mining with `eth_getWork` and `eth_submitWork`, and the Ethereum Classic rules) on top of unmodified Reth, so it tracks Reth releases without a fork. What that gives Ethereum Classic is a second, bounded implementation of the behaviour specific to a proof-of-work network (sync without a consensus layer, fork choice by total difficulty, Etchash, mining and the ETC rules) to compare against the reference client, without reimplementing the other layers: about 95% of the code in the `retc` binary comes from Reth and its libraries, with Reth's staged sync, MDBX and static-file storage, Rust's memory safety, and crates that ETC tooling can use as an SDK. The cost is more code to maintain, the shims and the known limitations documented below.

[`docs/architecture/README.md`](docs/architecture/README.md) describes the design, how the code plugs into Reth and the known limitations; [`docs/UPSTREAM_SHIMS.md`](docs/UPSTREAM_SHIMS.md) lists the shims Retc carries for lack of an extension point in Reth and the upstream change that would remove each.

## Contents

* [Status](#status)
* [Building](#building)
* [Tests](#tests)
* [Running a node](#running-a-node)
* [Mining](#mining)
* [Data directory and logs](#data-directory-and-logs)
* [RPC](#rpc)
* [Pruning](#pruning)
* [Snapshots and imports](#snapshots-and-imports)
* [Security notes](#security-notes)
* [Layout](#layout)
* [License](#license)

## Status

Retc validates, syncs and follows a proof-of-work chain from genesis, and mines for external miners or with its built-in CPU miner. It is new code and should be treated as experimental. It has no snap sync.

Block execution follows the Ethereum Classic rules from Frontier through Spiral, and those of the proposed Wasp fork on a chain that schedules it (see [Running a node](#running-a-node)): only legacy and EIP-2930 transactions are valid before Wasp, EIP-1559 and EIP-7702 ones too from it, and ECIP-1017 rewards are credited (5 ETC at Mordor block 1, 4 ETC from mainnet block 5,000,001). The [Crate map](docs/architecture/README.md#crate-map) says what each crate implements, and [Known limitations](docs/architecture/README.md#known-limitations) what the node does not do or does only in part.

What the design gives, as the code and its tests show:

* **Unmodified upstream Reth.** One pinned Reth release, no fork and no patch. Where Reth has no extension point, the code that stands in for one is an isolated shim, about 1,300 lines in all, each with the upstream change that would delete it. CI pins the Reth behaviour Retc relies on with "upgrade contract" tests.
* **Heaviest valid chain, block by block.** The in-process driver computes total difficulty and names a head to Reth's engine only when its verified work beats the local head: at the tip block by block, during catch-up chunk by chunk.
* **Work is checked before it is paid for.** During catch-up a seal is verified only once its header is hash-linked to the local chain, so a peer cannot choose which Etchash epochs the node computes, and nothing a peer sends is written to disk before it is linked and sealed, or fixed by the checkpoint.
* **State roots where they matter.** Besides Reth's check of each range's last block, the backfill verifies the state root of every block of a fork up to the block that overtakes the old head, and of the last 128 blocks of each chunk above the last required block.
* **A built-in checkpoint.** Each release carries a recent block of each network and a ladder of its ancestors, so a cheap chain that forks below it is refused with no operator action.
* **Chain-tip behaviour of a proof-of-work node.** Blocks dated up to 30 seconds ahead are held and imported when due, side blocks are served to peers and over RPC, and responses carry `totalDifficulty`.
* **Crash recovery.** A stop or crash at any stage, inside a fork's unwind included, recovers at the next start without manual steps; the one exception, an unreadable fork mark, stops the launch with a message naming the command that clears it.
* **Tested rules.** Block execution is checked against recorded `evm t8n` runs, Etchash against real mainnet blocks, and an end-to-end test runs two nodes on a private proof-of-work chain.

## Building

Requirements: Rust 1.100 or newer and network access to github.com and crates.io. Retc builds against a published Reth release (tag and commit in [`reth-rev`](reth-rev)), which Cargo fetches as git dependencies; no checkout of Reth is needed.

```sh
cargo check --workspace
cargo test --workspace
cargo build --release --bin retc        # jemalloc by default
```

The e2e test launches two nodes on a private proof-of-work chain and takes a minute or two:

```sh
cargo test -p etc-node --test e2e
```

The Etchash tests generate the real epoch caches (16.8 MB for epoch 0, 42 MB for epoch 195) and check ETC mainnet blocks 1 and 11,700,000; the dev profile builds `etc-etchash`, `etc-consensus` and `sha3` with optimisations so that they take a few seconds.

### Reproducible builds

The Linux archives of a release can be rebuilt bit for bit from its tag, to check that they hold what the source says. On a machine of the same architecture, with Docker:

```sh
git clone --branch <tag> https://github.com/reth-etc/retc && cd retc
docker build -f Dockerfile.reproducible -o out .
sha256sum out/*.tar.gz      # the hash of the release's archive
```

`Dockerfile.reproducible` pins the Rust version, the system packages and the build options. The macOS archive is not reproducible.

## Tests

`cargo test --workspace` runs the unit tests, the recorded `evm t8n` replays and the end-to-end tests. CI also runs the Ethereum Classic execution specs (ECES) fixtures, from [classix-dev/ethereum-classic-execution-specs](https://github.com/classix-dev/ethereum-classic-execution-specs), the way Reth runs the Ethereum Foundation fixtures. `eces-rev` pins the release (`tests-wasp@v0.1.0`, the forks from Frontier to Wasp; the devnet prerelease `tests-wasp-devnet@v0.0.0` has the same `fixtures.tar.gz`) and the SHA-256 of its `fixtures.tar.gz`. The `eces-tests` crate (`crates/eces-tests`, behind its `eces-tests` feature, so `cargo test --workspace` skips it) uses the runner and fixture models of Reth's `ef-tests` crate and runs:

* the `blockchain_tests` of every fork from Frontier to Wasp and of every transition between two forks (`GasRepriceToDieHardAt5`, `SpiralToWaspAt5`), the ommer tests included: each case starts from its genesis block (hash, encoding and state root checked) in a fresh Reth test database, and each block goes through `EtcConsensus`, `EtcEvmConfig` and the state root check, with its receipts compared. A valid block is written; an invalid one must be refused for the reason its `expectException` names, and the blocks after it run on the last valid one. The last block hash and the final state are compared at the end. The fixtures have no proof of work, so the seal check is off (the test-only `SealCheckPolicy::Off`, uncles included); every other rule runs, senders are recovered unchecked as the node's pipeline does (so `EtcConsensus` is what refuses a high `s` from Homestead), and an unknown network name fails the test;
* the `difficulty_tests`, against the difficulty formula with the mainnet schedule (Wasp, which mainnet does not schedule, has none);
* the `state_tests`: each post entry of each fork (in a transition directory, the fork at the test's block) runs its transaction (checked against the fixture's template) over the pre state through the same steps as the transaction tests, without the miner reward of the block (a state test has the fees alone), and the state root, logs hash and receipt are compared with the fixture's. A refused transaction must be refused for the reason of its `expectException` and leave the state as it was;
* the `transaction_tests`: each transaction goes through the steps a node takes for one in a block (decoding, sender recovery as the fork says, `EtcEvmConfig`'s block executor over a state where it can run, and the content rules of `EtcConsensus`), and is either accepted, with the sender, hash and intrinsic gas of the fixture, or refused for the reason the fixture names. A decoding error stands for the exceptions of its kind (a leading zero for each `RLP_LEADING_ZEROS_*` the fixtures name), as it does not say which field it is in; a set code transaction that does not decode from its recipient on is refused for its creation, its authorization format or an authority's signature, as the fixtures name it.

The fixtures must be the release `eces-rev` pins, in the four known formats; every fixture directory must be there and hold fixtures, each fixture's network must be its directory's, a test without entries fails, and a fixture with an unknown network or field fails to load. A block or state test entry with a known cause of failure is expected to fail, not skipped: it still runs, must fail in exactly that way, and fails the test if it passes or fails otherwise, so a fix of the cause shows up as a test to clean up. The cause is found per block, at the block's own number, and the checks after it still run: the receipts, the later blocks, the last block hash and the final state. The run prints how many cases or entries each reason covers per fork directory (`KnownFailure` in `crates/eces-tests/src/known.rs`; the lines show with `cargo test` even when the tests pass). Today there are four reasons:

* six `eth_frontier` `invalid_header` cases from Frontier to Defuse Difficulty Bomb that expect an invalid receipts root, which Retc does not verify before Atlantis;
* 234 blockchain cases and 208 state test entries whose creation lands on an account with storage, nonce 0 and no code, where evm2 drops the storage without reporting it ([known limitations](docs/architecture/README.md#known-limitations), [evm2 issue](https://github.com/alloy-rs/evm2/issues/1288)): the state root must differ, and be the fixture's once that storage is wiped; a blockchain case then goes on with the wiped state, so its later blocks and final state are checked;
* 16 blockchain cases and 14 state test entries with a gas price above 2^128, which alloy's `u128` transaction types cannot hold, so they are refused for an overflow when decoding instead of for lack of funds (no balance that large can exist on Ethereum Classic); a fixture that names the price overflow itself is explained by it;
* one blockchain case and one state test entry with a set code transaction that has both an empty authorization list and another chain id: evm2 refuses the empty list before it checks the chain id, and the fixture names the chain id. The transaction is invalid either way.

```sh
scripts/fetch-eces-tests.sh        # checks the SHA-256 and extracts into crates/eces-tests/eces-fixtures
cargo test --release -p eces-tests --features eces-tests
```

Each case creates and deletes a Reth test database (about 125,000 blockchain cases), so run with `TMPDIR` on tmpfs or a RAM disk, as CI does; on a disk the syncs of that many databases take hours. To move to another release, change `eces-rev` and run the script again.

## Running a node

```sh
./target/release/retc node --chain mordor --http
./target/release/retc init --chain mordor
./target/release/retc import --chain mordor mordor.rlp     # replay an RLP export
```

`--chain` takes `classic` (the default), `mordor` or the path to a genesis file. A genesis file whose `config` has an ETC fork key other than `homesteadBlock` (`gasRepriceBlock`, `dieHardBlock`, ...) is read in the [Ethereum Classic genesis format](https://github.com/etc-clients#ethereum-classic-genesis-file-format), the genesis file of [EIP-7949](https://eips.ethereum.org/EIPS/eip-7949) with the ETC fork keys: each key is its fork's block, an absent fork never activates, and the keys Retc does not know are ignored. Such a file brings no pins, checkpoint or boot nodes, whatever its chain id. Any other genesis file uses the Ethereum keys for the forks shared with Ethereum (`homesteadBlock`, `byzantiumBlock`, ...). The proposed Wasp fork (ECIP-1132, with ECIP-1131's base fee pinned to zero) is scheduled on no public network. A private chain activates it with `waspBlock` in the format, a key Retc reads although the format does not list it yet, and in the other reading with the five keys `eip1153FBlock`, `eip1559FBlock`, `eip5656FBlock`, `eip6780FBlock` and `eip7702FBlock`, all set to the same block (the optional `eip1559ElasticityMultiplier` and `eip1559InitialBaseFee` must be 1 and 0). The Wasp block then enters the fork id. From Wasp, types 2 and 4 are valid, every header carries `baseFeePerGas` 0 (a genesis in Wasp refuses another) and the miner gets every fee. A genesis whose chain id belongs to an Ethereum network (1, 3, 4, 5, 11155111, 17000, 560048) is refused; other ids, 1337 for instance, are accepted. A private chain in that other reading may set `minimumDifficulty` in `config` to change the difficulty floor of 131,072 (chain ids 61 and 63 accept only 131,072, and zero is refused); set the genesis `difficulty` to the same value. Each adjustment step is the parent difficulty divided by 2,048, so below 2,048 the difficulty stays at the floor, which suits tests. Only nodes that support the key can join such a chain, and it cannot schedule Thanos, Mystique or Spiral: their keys would make the file one of the format, which ignores `minimumDifficulty`.

`retc node` has no consensus layer and no Engine API. The in-process driver picks the peer with the most total difficulty, syncs to its chain a verified chunk at a time through the staged pipeline and then follows `NewBlock` announcements, switching to any valid chain with more total difficulty that forks within bounds: 90,000 blocks below the local head for a head near it, 500,000 for a far one. It never sends a safe or finalized hash.

Defaults of `retc node`:

* Network id 1 on `classic` and 7 on `mordor`; for a genesis file, its `networkId`, or else its chain id. `--network-id` sets another.
* Peers are found through Discv4 and DNS discovery.
* The transaction pool accepts legacy transactions, EIP-2930 ones once the head is at Magneto, and EIP-1559 and EIP-7702 ones once it is at Wasp. A peer's transaction must pay a gas price of at least 1 wei (`--txpool.minimal-protocol-fee`); one sent through the node's RPC may pay zero.
* A sender may hold up to 10,000 transactions in the pool (`--txpool.max-account-slots`; Reth's default is 16), so that a reorg whose two heads are at most 64 blocks apart re-injects every transaction of its old blocks; a deeper one re-injects none. After a backfill run the pool drops the transactions below their sender's nonce.
* The IPC RPC socket is `/tmp/retc.ipc`.
* The log file is `retc.log` (see [Data directory and logs](#data-directory-and-logs)).
* Mining is off; `--mine` turns it on (see [Mining](#mining)).
* The client id, announced to peers and answered by `web3_clientVersion`, is `retc/v<version>-<commit>/<target triple>`, for example `retc/v0.1.0-c960ab3/aarch64-apple-darwin`. `--identity` sets another.

`retc --help` lists the commands, and `retc <command> --help` the options of each.

The start of a Mordor sync looks like this:

```
04:53:09  Retc 0.1.0-c960ab3 (Reth x.y.z-abcdef0) | chain Mordor (id 63) | genesis 0xa68e..a3f1
04:53:09  Chain head #0 (0xa68e..a3f1) | total difficulty 131,072
04:53:29  Syncing Seals              |     65,537 /    100,000 ( 65.53%) | now 6,553 seals/s | head #0 of #17,392,398 (0.00%) | avg - blocks/s | peers 12 (12 usable)
04:53:29  Peers: 12 | usable as sync source: 12 | retc (83%), other (17%)
04:53:34  Sync target #100,000 (0xd0a4..8dfe) | chunk #1..#100,000 | peer 5a77da54
04:53:42  Reached sync target #100,000 (0xd0a4..8dfe) | 100,000 blocks in 7.7s
04:53:50  Syncing Seals              |     20,481 /    100,000 ( 20.48%) | now - seals/s | head #100,000 of #17,392,401 (0.57%) | avg 3,326 blocks/s | ETA 1h 26m | peers 12 (12 usable)
```

Design: [`docs/architecture/README.md`](docs/architecture/README.md), "How Retc plugs into Reth".

## Mining

`--mine` builds block templates and serves work to miners; it needs `--miner.etherbase <ADDRESS>`, the address paid the block rewards, and refuses to start without one or with the zero address. Without `--mine` no work is served, and `eth_coinbase` still answers a given `--miner.etherbase`. A node with no peers mines on its head from boot; otherwise it waits until its initial sync is over and the head's total difficulty is indexed. No work is served during a backfill run.

Miners reach the node in three ways:

* External miners use `eth_getWork`, `eth_submitWork` and `eth_submitHashrate` (see [RPC](#rpc)). Solutions are checked one at a time, over the full dataset once it exists (the first submission starts generating it) and over the epoch cache until then, and queued for the driver; `true` means queued. A solution submitted during a backfill run is refused, and one still queued at shutdown is lost.
* The built-in CPU miner, with `--miner.threads <N>`, is a client of the same work and submit functions.
* A private chain: `--chain <genesis.json> --mine --miner.etherbase <ADDRESS> --miner.threads <N>`, with a low `minimumDifficulty` in the genesis `config` for fast blocks, in a genesis without the format's ETC fork keys (see [Running a node](#running-a-node)). `--dev` and `--auto-mine`, Reth's proof-of-authority chain, are refused.

**Do not expose `eth` on a public interface of a mining node.** Each `eth_submitWork` call costs a hash and calls are checked in turn, so whoever reaches `eth` can load the node.

Flags (besides `--mine` and `--miner.etherbase`):

* `--miner.extradata <DATA>` sets the extra data of mined blocks (raw text, at most 32 bytes; a longer value is dropped with a warning). The default is the client id's short form, `retc/v<version>/<os>`.
* `--miner.recommit <DURATION>` is the interval at which the template is rebuilt when new transactions arrived (`2s` by default, at least `1s`). It grows when a rebuild is cut off by the timer.
* `--miner.gaslimit <GAS>` is the gas limit mined blocks vote toward: 8,000,000 by default for chain ids 61 and 63, 30,000,000 otherwise. It is Reth's `--builder.gaslimit`.
* `--miner.gasprice <WEI>` is the minimum gas price, decimal or 0x-hex, for a transaction to be mined (1 gwei by default; 0 means the default). It is also the pool's price floor (below). `miner_setGasPrice` changes it at run time.
* `--miner.noverify` skips the seal check of submitted solutions.
* `--miner.threads <N>` runs the built-in CPU miner with `N` search threads, alongside the work served to external miners (0 by default). It needs `--mine`; without it the flag is ignored with a warning.
* `--ethash.dagdir <DIR>` is where datasets are stored: `~/.etchash` on Linux, `~/Library/Etchash` on macOS and `%LOCALAPPDATA%\Etchash` on Windows by default, outside the datadir so wiping it does not cost a regeneration; existing files are reused.
* `--ethash.dagsinmem <N>` is the number of datasets kept mapped in memory (1 by default, plus the next epoch's), and `--ethash.dagsondisk <N>` the number of dataset files kept on disk (2 by default, plus the next epoch's).

A mining node generates the full Etchash dataset of the work's epoch when its first solution is submitted or its first thread starts: about 4.3 GiB at mainnet epoch 420 and minutes of all-core work. Once a dataset is in use, the next epoch's is generated ahead in the background. Old files are deleted when a generation ends, so during one the disk holds `--ethash.dagsondisk` + 1 dataset files: about 13 GiB at epoch 420 with the defaults.

Mining-related behaviour:

* On every node the pool refuses as underpriced the transactions of others that pay less than the miner's gas price (`--miner.gasprice`). Transactions sent through the node's own RPC and those of `--txpool.locals` senders are exempt; `--txpool.nolocals` removes the RPC exemption. Raising the price with `miner_setGasPrice` drops the pool's transactions of others that now pay less, and the same sender's later-nonce transactions wait behind the gap.
* A template carries the transactions that fit, the node's own first and then the others, each group best-paying first, and up to two uncles. It is rebuilt when the head changes, when a new uncle candidate appears, and on the recommit timer when new transactions arrived. While mining, a new head is first served as an empty template; `pending` shows the full template that follows. Without `--mine` the same timer rebuilds the pending block, so `pending` includes new transactions.
* When two blocks have the same total difficulty and number, a block mined to the node's `--miner.etherbase` or to a `--txpool.locals` address takes the head from another author's block and keeps it; between two other authors a coin decides.

Not implemented: pushing work to URLs, and the `miner_*` setters other than `miner_setGasPrice` (including `miner_start` and `miner_stop`).

## Data directory and logs

Without `--datadir`, the data directory is `reth/<chain id>` under the operating system's data directory: `~/.local/share/reth/61` on Linux and `~/Library/Application Support/reth/61` on macOS for classic (Mordor's chain id is 63). With `--datadir <path>` it is `<path>/<chain id>`. It holds the database, the static files, the node key and the configuration file `reth.toml`, which also records the prune configuration.

The file log is `<cache dir>/reth/logs/<chain id>/retc.log`: `~/.cache/reth/logs/61/retc.log` on Linux and `~/Library/Caches/reth/logs/61/retc.log` on macOS. Its filter is `--log.file.filter`, `debug` by default; `--log.file.directory` and `--log.file.name` change the place and the name.

Names fixed by Reth stay as they are: metrics are prefixed `reth_` (with `reth_info`), the log target of the startup and `Status` lines is `reth::cli`, and the lines `init` and `import` print at start and the crash handler's message say `reth`.

## RPC

* `net_version` answers the network id (1 for classic, 7 for mordor); `eth_chainId` the chain id (61 or 63).
* `eth` block and header responses carry `totalDifficulty`.
* The `safe` and `finalized` tags are normally unset, since the node never receives either; a pipeline unwind can store its target as both.
* `eth_gasPrice` and `eth_maxPriorityFeePerGas` keep the last sampled price over empty blocks, starting from `--gpo.default-suggested-fee` or else `--miner.gasprice`. `miner_setGasPrice` does not change them.
* The mining methods `eth_getWork`, `eth_submitWork`, `eth_submitHashrate`, `eth_hashrate`, `eth_getHashrate`, `eth_mining`, `eth_coinbase` and `eth_etherbase` are in `eth` on every node. Without `--mine` there is no work and `eth_mining` is false; `eth_coinbase` and `eth_etherbase` answer `--miner.etherbase` when one was given and an error otherwise. `eth_submitHashrate` takes the rate as a quantity or a JSON number. `miner_setGasPrice` is served with `miner` in `--http.api` or `--ws.api` (or `all`); IPC serves Reth's fixed selection, which includes `eth` and `miner`.
* `eth_getBlockByNumber` and `eth_getHeaderByNumber` answer `pending` with the unsealed block the node is building on its head (`hash`, `nonce`, `miner` and `totalDifficulty` null; without `--mine` its coinbase is zero). Other `pending` queries run on Reth's own pending block.
* `eth_syncing` is `false` unless the node syncs towards a block more than 8 above its head, which it reports as `highestBlock`.
* `eth_getBlockByHash` also answers side blocks among the last 128 blocks the engine executed.
* A poll of an `eth_newBlockFilter` or `eth_newFilter` filter delivers every canonical block since the last poll and its logs, including the new chain's blocks after a reorg; logs of orphaned blocks are not withdrawn (no `removed: true`). A `fromBlock` or `toBlock` given as a tag bounds nothing, as in the reference behaviour.
* RPC reward traces (`trace_block`, `trace_filter`) use Ethereum's reward ladder after Atlantis, not ECIP-1017's.

## Pruning

`--full` and `--minimal` keep 90,000 blocks of history (`FORK_VERIFY_DEPTH`), the deepest fork the node follows for a head near its own, so a pruned node performs the same near-head reorgs as an archive one. Pruning runs while the node syncs and follows the chain; `retc prune` runs one full pass over a stopped node's data directory.

* `--full` prunes senders and keeps the transaction lookup and all bodies; receipts, account history and storage history are kept for 90,000 blocks.
* `--minimal` also prunes the transaction lookup and keeps bodies for 90,000 blocks.
* Changeset static files are deleted whole, so the real retention is the distance plus up to one file (500,000 blocks by default, 10,000 under `--minimal`).
* A fork that needs a deeper unwind is refused before anything is written, and the driver retries it after an hour.
* Explicit `--prune.*` flags and `--prune.minimum-distance` override the presets and can go below what a 90,000-block reorg needs.
* Starting an archive data directory with `--full` or `--minimal` prunes it irreversibly: the prune configuration is saved in `reth.toml`.

## Snapshots and imports

* `retc download` takes the latest snapshot from `https://snapshots.retc.dev` (`--list` shows them); `--manifest-url <URL>`, `--manifest-path <PATH>` or `-u <URL>` names another source. `--archive`, `--full` and `--minimal` all take what they need from the same archive snapshot. Mainnet and Mordor snapshots are published.
* `retc snapshot-manifest --chain-id` defaults to 61.
* `retc import` replays an RLP export. `retc import-checked` does the same and also applies the uncle ancestry rules (the uncle's parent among the last 7 ancestors, difficulty against it, no double reward), which `retc import`, `retc re-execute` and `retc stage` skip with a warning; it does not take `--no-state`.
* `retc import-era` needs `--path` or `--url`: there is no ERA host for Ethereum Classic.
* A data directory cannot be imported: a node syncs from genesis or imports an RLP export.

## Security notes

What the node does against a hostile peer:

* An announced block is checked before it is imported: its header against its parent, its Etchash seal and its body against the header. Concurrent seal checks are bounded, only a few Etchash epochs are kept in memory, and an announced block whose parent is more than 1,024 blocks below the head is ignored. A peer whose block fails its seal is disconnected.
* To catch up, the node does not jump to the head a peer claims. It downloads the peer's chain in chunks of up to 100,000 headers anchored to the local chain and checks each header against its parent; seals are verified only once the chunk links to the local chain (none at or below the checkpoint, which fixes them), and nothing is written before that. Before a chunk is handed over, up to eight other peers are asked for their header at its tip, and the heavier chain is kept if one differs.
* The release's built-in checkpoint, its ladder of ancestors, the chain spec's pins and `--required-block-hashes` name blocks every followed chain must hold; a chain or peer that shows another block at one of those numbers is refused.
* A fork may attach up to 90,000 blocks below the local head for a near head and up to 500,000 for a far one, found by a common-ancestor search; a deeper fork is refused.
* Failed claims cool down, stalled sync targets and backfill runs are given up, and header and ancestor fetches are bounded per peer and in total.
* `eth_submitWork` costs an Etchash hash per call (a light one, a few milliseconds at mainnet epochs, until the dataset exists), so do not serve `eth` on an untrusted interface of a mining node.

The residual risks and their scope are in [Known limitations](docs/architecture/README.md#known-limitations); the sync's side is detailed in [`docs/architecture/sync.md`](docs/architecture/sync.md) and the cheap-chain attack in [`docs/architecture/cheap-chain.md`](docs/architecture/cheap-chain.md).

## Layout

```
Cargo.toml                 workspace, lints, profiles, dependency pins and [patch] blocks
bin/retc/                  the binary
crates/etc-chainspec/      chain specs, hardforks, fork ids, bootnodes, --chain parser, the difficulty formula
crates/etc-etchash/        the Etchash algorithm: epochs, caches, light and full hash, seal hash, the verifier, the dataset
crates/etc-consensus/      uncles, required blocks, EtcConsensus (depends on etc-etchash)
crates/etc-evm/            spec mapping, rewards, EtcEvmFactory, EtcBlockExecutor, EtcEvmConfig
crates/etc-engine/         payload types, TD store and table, engine tree configuration
crates/etc-network/        PoW networking: block import, announcements, network construction (depends on etc-engine)
crates/etc-sync/           PoW driver, chunked backfill, the link between them, the local-block input (depends on etc-engine, etc-network)
crates/etc-mining/         templates, work, submission, mining RPC, pending block (depends on etc-sync)
crates/etc-cpu-miner/      the built-in CPU miner (depends on etc-mining, etc-etchash only)
crates/etc-node/           EtcNode, component builders, eth API, subcommands, launch, e2e tests (depends on all of the above)
crates/eces-tests/         the ECES fixture runner (feature `eces-tests`), see Tests
scripts/                   update-checkpoint.sh, check-reth-rev.sh, fetch-eces-tests.sh
eces-rev                   the pinned ECES fixtures release and its SHA-256
docs/architecture/         what the code cannot say: sync, cheap-chain, the architecture map
docs/UPSTREAM_SHIMS.md     the shims for lack of a Reth extension point, and the upstream change for each
```

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT license](LICENSE-MIT), at your option, the same terms as Reth.

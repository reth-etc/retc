//! The proof-of-work sync of `retc`: the in-process [`driver`] that replaces the consensus layer,
//! the engine's [`backfill`] that writes the chunks it verified, the [`link`] between the two,
//! the [`fork_mark`] that makes the backfill's unwind of a fork crash-safe, the [`local`] input
//! through which the node's own blocks reach the driver and the [`report`] that says what the
//! sync is doing. The crate sits above `etc-engine` and `etc-network` and below
//! `etc-node`, which starts the driver and the backfill (`etc_node::launch`).
//!
//! Design: `docs/architecture/sync.md`.

pub mod backfill;
pub mod driver;
pub mod fork_mark;
pub mod link;
pub mod local;
pub mod report;

#[cfg(test)]
mod test_utils;

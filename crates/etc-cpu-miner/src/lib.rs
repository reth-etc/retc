//! The Retc CPU miner. Its only workspace dependencies are `etc-mining` and `etc-etchash`: it
//! reaches the node only through the public API of `etc-mining`, as `eth_getWork` does.

pub mod args;
pub mod meter;
pub mod miner;
pub mod search;

pub use args::CpuMinerArgs;
pub use miner::{CpuMiner, CpuMinerHandle};

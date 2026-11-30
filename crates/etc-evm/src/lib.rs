//! Ethereum Classic EVM configuration for Reth: [`spec`] (ETC forks to evm2 specs), [`rewards`]
//! (ECIP-1017), [`EtcEvmFactory`] (legacy and EIP-2930 transactions only, Spiral without
//! `BASEFEE`), [`EtcBlockExecutor`] (Ethereum execution with ECIP-1017 rewards) and
//! [`EtcEvmConfig`], the `ConfigureEvm` that ties them together. The [`shim`] modules stand in
//! for missing Reth and evm2 extension points (`docs/UPSTREAM_SHIMS.md`, items 2, 3 and 7).

mod assembler;
pub use assembler::EtcBlockAssembler;

pub mod rewards;
pub mod spec;

pub mod shim;
pub use shim::{
    config::EtcEvmConfig,
    executor::{EtcBlockExecutor, EtcBlockExecutorFactory},
};

mod reward_hook;

mod factory;
pub use factory::{etc_tx_registry, EtcEvmFactory};

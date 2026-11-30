//! Code that exists only because Reth and evm2 lack an extension point, one module per
//! capability. Each module starts with an `UPSTREAM SHIM` header naming its item of
//! `docs/UPSTREAM_SHIMS.md` and the upstream change that makes it unnecessary; the doc has the
//! removal steps.

pub mod config;
pub mod executor;
pub mod spiral_opcodes;

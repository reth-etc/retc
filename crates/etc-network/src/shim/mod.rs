//! Code that exists only because Reth lacks an extension point, one module per capability. Each
//! module starts with an `UPSTREAM SHIM` header naming its item of `docs/UPSTREAM_SHIMS.md` and
//! the Reth capability that makes it unnecessary; the doc has the removal steps. A module is
//! deleted whole.

pub mod peers_config;
pub mod status_td;
pub mod side_blocks;

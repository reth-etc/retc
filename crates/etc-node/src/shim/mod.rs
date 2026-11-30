//! Code that exists only because Reth lacks an extension point, one module per capability. Each
//! module starts with an `UPSTREAM SHIM` header naming its item of `docs/UPSTREAM_SHIMS.md` and
//! the Reth capability that makes it unnecessary; the doc has the removal steps. The ETC policy
//! stays outside (`crate::pool`).

pub(crate) mod pool_builder;

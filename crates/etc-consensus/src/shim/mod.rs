//! Code that exists only because Reth lacks an extension point, one module per capability. Each
//! module starts with an `UPSTREAM SHIM` header naming what Reth lacks and what makes it
//! unnecessary. The consensus rules themselves are not here.

pub mod ancestors;
pub mod engine_error;

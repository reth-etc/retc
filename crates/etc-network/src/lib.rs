//! Proof-of-work networking for Reth's `NetworkBuilder`, below the sync and the node assembly:
//! block import and announcements ([`EtcBlockImport`], [`EtcBlockAnnouncement`]), the slot the
//! driver reads the network's handles from ([`PowNetwork`], [`PowNetworks`]), [`build_network`],
//! [`request_headers`] and the [`shim`] modules (real total difficulty in `Status`, peer scoring
//! for small networks). It depends on `etc-engine` and knows neither the sync nor `EtcNode`.
//!
//! Design: `docs/architecture/README.md`, "Crate map"; `docs/architecture/sync.md`, "Network
//! block import".

mod excuse_empty;
mod network;
pub mod shim;

pub use excuse_empty::{ExcuseEmpty, Noted};
pub use network::{
    build_network, in_relay_window, request_headers, EtcBlockAnnouncement, EtcBlockImport,
    EtcNetworkPrimitives, PowNetwork, PowNetworks, ANNOUNCEMENT_CHANNEL_CAPACITY,
};
pub use shim::{side_blocks::SideLookup, status_td::EtcNetwork};

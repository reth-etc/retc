//! Ethereum Classic bootnodes and DNS discovery trees: the public enode lists and DNS trees of
//! Classic and Mordor.

use reth_network_peers::{parse_nodes, NodeRecord};

/// Ethereum Classic mainnet bootnodes (AMS, NYC, SFO).
pub const CLASSIC_BOOTNODES: &[&str] = &[
    "enode://6b6ea53a498f0895c10269a3a74b777286bd467de6425c3b512740fcc7fbc8cd281dca4ab041dd97d62b38f3d0b5b05e71f48d28a3a2f4b5de40fe1f6bf05531@157.245.77.211:30303",
    "enode://16264d48df59c3492972d96bf8a39dd38bab165809a3a4bb161859a337de38b2959cc98efea94355c7a7177cd020867c683aed934dbd6bc937d9e6b61d94d8d9@64.225.0.245:30303",
    "enode://55bbc7f0ffa2af2ceca997ec195a98768144a163d389ae87b808dff8a861618405c2582451bbb6022e429e4bcd6b0e895e86160db6e93cdadbcfd80faacf6f06@164.90.144.106:30303",
];

/// Mordor testnet bootnodes.
pub const MORDOR_BOOTNODES: &[&str] = &[
    "enode://4539a067ae1f6a7ffac509603ba37baf772fc832880ddc67c53f292b6199fb048267f0311c820bc90bfd39ec663bc6b5256bdf787ec38425c82bde6bc2bcfe3c@146.190.124.232:30303",
];

/// EIP-1459 DNS discovery tree for Ethereum Classic mainnet.
pub const CLASSIC_DNS_NETWORK: &str =
    "enrtree://AJE62Q4DUX4QMMXEHCSSCSC65TDHZYSMONSD64P3WULVLSF6MRQ3K@all.classic.etcdisco.net";

/// EIP-1459 DNS discovery tree for Mordor.
pub const MORDOR_DNS_NETWORK: &str =
    "enrtree://AJE62Q4DUX4QMMXEHCSSCSC65TDHZYSMONSD64P3WULVLSF6MRQ3K@all.mordor.etcdisco.net";

/// Returns the parsed Ethereum Classic mainnet bootnodes.
pub fn classic_nodes() -> Vec<NodeRecord> {
    parse_nodes(CLASSIC_BOOTNODES)
}

/// Returns the parsed Mordor bootnodes.
pub fn mordor_nodes() -> Vec<NodeRecord> {
    parse_nodes(MORDOR_BOOTNODES)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bootnodes_parse() {
        assert_eq!(classic_nodes().len(), 3);
        assert_eq!(mordor_nodes().len(), 1);
    }
}

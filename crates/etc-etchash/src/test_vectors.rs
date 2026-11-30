//! Headers and schedules shared by the tests of several modules.

use crate::epoch::EpochSchedule;
use alloy_consensus::Header;
use alloy_primitives::{address, b256, hex, Bytes, B64, U256};

pub(crate) const CLASSIC: EpochSchedule = EpochSchedule::new(Some(11_700_000));
pub(crate) const MORDOR: EpochSchedule = EpochSchedule::new(Some(2_520_000));
pub(crate) const ETHASH: EpochSchedule = EpochSchedule::new(None);

/// ETC mainnet block 1 (identical to Ethereum mainnet block 1).
pub(crate) fn etc_block_1() -> Header {
    Header {
        parent_hash: b256!("0xd4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3"),
        ommers_hash: b256!("0x1dcc4de8dec75d7aab85b567b6ccd41ad312451b948a7413f0a142fd40d49347"),
        beneficiary: address!("0x05a56e2d52c817161883f50c441c3228cfe54d9f"),
        state_root: b256!("0xd67e4d450343046425ae4271474353857ab860dbc0a1dde64b41b5cd3a532bf3"),
        transactions_root: b256!(
            "0x56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421"
        ),
        receipts_root: b256!("0x56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421"),
        difficulty: U256::from(0x3ff800000u64),
        number: 1,
        gas_limit: 5000,
        gas_used: 0,
        timestamp: 1_438_269_988,
        extra_data: Bytes::from_static(&hex!("476574682f76312e302e302f6c696e75782f676f312e342e32")),
        mix_hash: b256!("0x969b900de27b6ac6a67742365dd65f55a0526c41fd18e1b16f1a1215c2e66f59"),
        nonce: B64::from(hex!("539bd4979fef1ec4")),
        ..Default::default()
    }
}

/// ETC mainnet block 11,700,000, the first Etchash block.
pub(crate) fn etc_block_11700000() -> Header {
    Header {
        parent_hash: b256!("0xadaa50fd7a72baa19df873163b563c7cfa5ad254ca8dcf3b019076499e219e2e"),
        ommers_hash: b256!("0x1dcc4de8dec75d7aab85b567b6ccd41ad312451b948a7413f0a142fd40d49347"),
        beneficiary: address!("0xdf7d7e053933b5cc24372f878c90e62dadad5d42"),
        state_root: b256!("0x373bd9a0991eff6c03f5ead0f25a0466a2ae10cf80cb37bd51d144f68668af29"),
        transactions_root: b256!(
            "0x56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421"
        ),
        receipts_root: b256!("0x56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421"),
        difficulty: U256::from(0x317df020bde4u64),
        number: 11_700_000,
        gas_limit: 0x7a6d21,
        gas_used: 0,
        timestamp: 0x5fc2a999,
        extra_data: Bytes::from_static(&hex!("7374726174756d2d65752d31")),
        mix_hash: b256!("0x5f688fe8043392fd60d661edd5744dcb3d557042d3e472e7a708294c34216fb8"),
        nonce: B64::from(hex!("69710a743181b923")),
        ..Default::default()
    }
}

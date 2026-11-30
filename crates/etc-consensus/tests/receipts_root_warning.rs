//! The warnings about the receipts root before Atlantis. The flags are per process, so this file
//! has one test, which is the only one that sets them.

use alloy_consensus::{Block, BlockBody, Header, EMPTY_ROOT_HASH};
use etc_chainspec::CLASSIC;
use etc_consensus::EtcConsensus;
use reth_consensus::FullConsensus;
use reth_execution_types::BlockExecutionResult;
use reth_primitives_traits::{RecoveredBlock, SealedBlock};
use reth_tracing::{tracing, tracing_subscriber::fmt};
use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn validate(consensus: &EtcConsensus<etc_chainspec::EtcChainSpec>, number: u64) {
    let header = Header {
        number,
        gas_limit: 5000,
        transactions_root: EMPTY_ROOT_HASH,
        receipts_root: EMPTY_ROOT_HASH,
        ..Default::default()
    };
    let block = Block { header, body: BlockBody::default() };
    let block = RecoveredBlock::new_sealed(SealedBlock::seal_slow(block), Vec::new());
    let result = BlockExecutionResult::default();
    consensus.validate_block_post_execution(&block, &result, None, None).unwrap();
}

#[test]
fn each_warning_is_logged_once_and_only_before_atlantis() {
    let captured = Captured::default();
    let writer = captured.clone();
    let subscriber = fmt().with_ansi(false).with_writer(move || writer.clone()).finish();
    let consensus = EtcConsensus::new(CLASSIC.clone());
    tracing::subscriber::with_default(subscriber, || {
        validate(&consensus, 8_772_000);
        consensus.warn_pre_atlantis_receipts(8_772_000, true);
        assert!(captured.0.lock().unwrap().is_empty(), "a block from Atlantis on warned");

        validate(&consensus, 1);
        validate(&consensus, 2);
        consensus.warn_pre_atlantis_receipts(3, true);
        consensus.warn_pre_atlantis_receipts(4, true);
    });
    let logs = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    assert_eq!(logs.matches("is not verified").count(), 1, "{logs}");
    assert_eq!(logs.matches("Mining before Atlantis").count(), 1, "{logs}");
}

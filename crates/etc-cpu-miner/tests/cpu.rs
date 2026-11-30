//! The CPU miner over a real dataset store.

use alloy_consensus::Header;
use alloy_primitives::U256;
use etc_cpu_miner::{CpuMiner, CpuMinerArgs};
use etc_etchash::{store::DatasetStore, EpochSchedule};
use etc_mining::{hashrate::LocalRate, submit::Submitter, work::WorkRegistry};
use reth_ethereum_primitives::Block;
use reth_primitives_traits::RecoveredBlock;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

/// Generates the 1 GiB epoch-0 dataset in a temporary directory, then mines on it.
#[tokio::test]
#[ignore = "generates a 1 GiB dataset"]
async fn cpu_miner_seals_a_difficulty_16_block_on_epoch_0() {
    let schedule = EpochSchedule::new(None);
    let dir = std::env::temp_dir().join(format!("retc-cpu-miner-{}", rand::random::<u64>()));
    let args = CpuMinerArgs { threads: 2, dagdir: dir.clone(), dags_in_mem: 1, dags_on_disk: 1 };
    let store = DatasetStore::new(&args.dagdir, args.dags_in_mem, args.dags_on_disk, schedule);
    let registry = WorkRegistry::new(schedule);
    let (submitter, queued) = Submitter::for_tests(registry.clone(), false);
    let handle =
        CpuMiner::spawn(&args, registry.subscribe_work(), submitter, LocalRate::default(), store);
    assert!(handle.is_running());

    let header =
        Header { number: 1, difficulty: U256::from(16), gas_limit: 5000, ..Default::default() };
    let block = Block { header, body: Default::default() };
    let work = registry.insert(Arc::new(RecoveredBlock::new_unhashed(block, vec![])));
    registry.publish_work(Some(work));

    let started = Instant::now();
    while queued.all().is_empty() {
        assert!(started.elapsed() < Duration::from_secs(1200), "no seal");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!("sealed after {:?}", started.elapsed());
    assert_eq!(queued.all()[0].number, 1);
    handle.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

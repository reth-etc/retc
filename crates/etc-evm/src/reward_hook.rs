//! The ETC part of block execution: [`apply_rewards`] credits the ECIP-1017 rewards of
//! [`crate::rewards`] when a block finishes. It stays when Reth offers a reward hook
//! (`docs/UPSTREAM_SHIMS.md`, item 3).

use crate::rewards::{block_rewards, reward_era};
use alloy_primitives::{map::AddressMap, U256};
use etc_chainspec::{EtcChainSpec, EtcHardforks};
use evm2::{
    evm::{AccountInfo, PendingState},
    interpreter::Host,
    BaseEvmTypes,
};
use reth_evm::{execute::map_database_error, BlockExecutionError, BlockExecutor};
use reth_evm_ethereum::{EthBlockExecutor, RethReceiptBuilder};

/// Reth's Ethereum executor as [`crate::EtcBlockExecutorFactory`] configures it.
pub(crate) type EthExecutor<'a> = EthBlockExecutor<'a, BaseEvmTypes, &'a RethReceiptBuilder>;

/// The reward era of block `block_number` on `chain_spec`, see [`reward_era`].
pub(crate) fn reward_era_at(chain_spec: &EtcChainSpec, block_number: u64) -> u64 {
    reward_era(block_number, chain_spec.ecip1017_era_rounds(), chain_spec.ecip1017_block())
}

/// Credits the block and uncle rewards of the block `executor` ran to the beneficiary and the
/// uncle beneficiaries. `era` is the block's reward era, see [`reward_era_at`].
pub(crate) fn apply_rewards(
    executor: &mut EthExecutor<'_>,
    era: u64,
) -> Result<(), BlockExecutionError> {
    // `Host::block_env` is the only accessor of the block environment and takes `&mut self`.
    let block = executor.evm_mut().block_env();
    let block_number = block.number.to::<u64>();
    let beneficiary = block.beneficiary;
    let ommers = executor.context().ommers;
    let rewards = block_rewards(block_number, era, ommers.iter().map(|ommer| ommer.number));
    let mut increments = AddressMap::<U256>::default();
    for (ommer, reward) in ommers.iter().zip(rewards.uncles) {
        let total = increments.entry(ommer.beneficiary).or_default();
        *total = total.wrapping_add(reward);
    }
    let total = increments.entry(beneficiary).or_default();
    *total = total.wrapping_add(rewards.miner);

    let mut pending = PendingState::default();
    for (address, increment) in increments {
        let original = executor.evm_mut().read_account_info(&address).map_err(map_database_error)?;
        let mut current = original.clone().unwrap_or_else(AccountInfo::empty);
        // Wraps in 256 bits like the reference, whose rewards wrap from era 97.
        current.balance = current.balance.wrapping_add(increment);
        pending.insert_account(address, original, Some(current));
    }
    executor.commit_pending_state(&pending);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        rewards::{uncle_inclusion_bonus, uncle_reward, winner_reward_by_era, BASE_BLOCK_REWARD},
        EtcEvmConfig,
    };
    use alloy_consensus::{Header, SignableTransaction, TxEip1559, TxLegacy};
    use alloy_genesis::Genesis;
    use alloy_primitives::{address, Address, Bytes, Signature, TxKind};
    use etc_chainspec::{EtcForkBlocks, EtcParams, CLASSIC, MORDOR};
    use evm2::{
        block::ethereum::dao_fork::{DAO_HARDFORK_ACCOUNTS, DAO_HARDFORK_BENEFICIARY},
        bytecode::Bytecode,
        evm::{registry::HandlerError, InMemoryDB},
    };
    use reth_chainspec::Chain;
    use reth_ethereum_primitives::{Block, BlockBody};
    use reth_ethereum_primitives::{Receipt, TransactionSigned};
    use reth_evm::{
        execute::BlockValidationError, BlockExecutionOutput, ConfigureEvm, Executor,
    };
    use reth_primitives_traits::RecoveredBlock;
    use std::assert_matches;
    use std::sync::{mpsc, Arc};

    const MINER: Address = address!("0x893defcfe8dc3b7fe2b95c2ddd6415ac2f1eb582");
    const SENDER: Address = address!("0xa94f5374fce5edbc8e2a8697c15331677e6ebf0b");
    const CONTRACT: Address = address!("0x000000000000000000000000000000000000c001");
    const TOUCHED: Address = address!("0x000000000000000000000000000000000000e000");

    fn ommer(number: u64, beneficiary: Address) -> Header {
        Header { number, beneficiary, ..Default::default() }
    }

    fn block(
        number: u64,
        ommers: Vec<Header>,
        transactions: Vec<TransactionSigned>,
    ) -> RecoveredBlock<Block> {
        let senders = vec![SENDER; transactions.len()];
        RecoveredBlock::new_unhashed(
            Block {
                header: Header {
                    number,
                    beneficiary: MINER,
                    gas_limit: 8_000_000,
                    ..Default::default()
                },
                body: BlockBody { transactions, ommers, withdrawals: None },
            },
            senders,
        )
    }

    fn execute(
        chain: &Arc<EtcChainSpec>,
        db: InMemoryDB,
        block: &RecoveredBlock<Block>,
    ) -> BlockExecutionOutput<Receipt> {
        EtcEvmConfig::new(chain.clone()).batch_executor(db).execute(block).unwrap()
    }

    fn balance(output: &BlockExecutionOutput<Receipt>, address: Address) -> U256 {
        output
            .state
            .account(&address)
            .and_then(|a| a.info.as_ref())
            .map_or(U256::ZERO, |i| i.balance)
    }

    /// The evm2 handler error that made a block invalid.
    fn handler_error(error: &BlockExecutionError) -> &HandlerError {
        let BlockExecutionError::Validation(BlockValidationError::InvalidTx { error, .. }) = error
        else {
            panic!("not a transaction error: {error}")
        };
        error.as_any().downcast_ref().expect("evm2 handler error")
    }

    #[test]
    fn mainnet_era_boundary() {
        let last_of_era_0 =
            execute(&CLASSIC, InMemoryDB::default(), &block(5_000_000, vec![], vec![]));
        assert_eq!(balance(&last_of_era_0, MINER), U256::from(BASE_BLOCK_REWARD));

        let uncle = address!("0x000000000000000000000000000000000000a001");
        let first_of_era_1 = execute(
            &CLASSIC,
            InMemoryDB::default(),
            &block(5_000_001, vec![ommer(5_000_000, uncle)], vec![]),
        );
        let reward = winner_reward_by_era(1);
        assert_eq!(reward, U256::from(4_000_000_000_000_000_000u128));
        assert_eq!(balance(&first_of_era_1, MINER), reward + uncle_inclusion_bonus(1));
        // From era 1 on an uncle gets a flat 1/32 of the winner reward regardless of depth.
        assert_eq!(balance(&first_of_era_1, uncle), reward / U256::from(32));
    }

    #[test]
    fn mordor_pays_etc_rewards_from_block_one() {
        // Mordor activates Atlantis (Byzantium) at genesis; Ethereum would pay 3 ETH here.
        let output = execute(&MORDOR, InMemoryDB::default(), &block(1, vec![], vec![]));
        assert_eq!(balance(&output, MINER), U256::from(5_000_000_000_000_000_000u128));
        // Mordor eras are 2,000,000 blocks long.
        let output = execute(&MORDOR, InMemoryDB::default(), &block(2_000_001, vec![], vec![]));
        assert_eq!(balance(&output, MINER), U256::from(4_000_000_000_000_000_000u128));
    }

    #[test]
    fn era_zero_uncles_follow_the_frontier_formula() {
        let near = address!("0x000000000000000000000000000000000000a001");
        let far = address!("0x000000000000000000000000000000000000a002");
        let output = execute(
            &CLASSIC,
            InMemoryDB::default(),
            &block(100, vec![ommer(99, near), ommer(94, far)], vec![]),
        );
        assert_eq!(balance(&output, near), U256::from(7 * BASE_BLOCK_REWARD / 8));
        assert_eq!(balance(&output, far), U256::from(2 * BASE_BLOCK_REWARD / 8));
        assert_eq!(
            balance(&output, MINER),
            U256::from(BASE_BLOCK_REWARD) + uncle_inclusion_bonus(0) * U256::from(2)
        );
    }

    #[test]
    fn frontier_rewards_until_ecip1017_activates() {
        // Mainnet's era length with Gotham two fifths of an era late: the flat Frontier
        // reward is paid until the activation and the era counted from block 1 from then on, so
        // the first era 1 blocks still pay 5 ETC with Frontier uncle rewards.
        let chain = Arc::new(EtcChainSpec::new(
            Chain::from_id(1337),
            Genesis::default(),
            EtcForkBlocks { gotham: Some(7_000_000), ..EtcForkBlocks::classic() },
            EtcParams { ecip1017_era_rounds: 5_000_000, ..Default::default() },
        ));
        let uncle = address!("0x000000000000000000000000000000000000a001");
        let before = execute(
            &chain,
            InMemoryDB::default(),
            &block(6_000_000, vec![ommer(5_999_994, uncle)], vec![]),
        );
        assert_eq!(
            balance(&before, MINER),
            U256::from(BASE_BLOCK_REWARD) + uncle_inclusion_bonus(0)
        );
        assert_eq!(balance(&before, uncle), U256::from(2 * BASE_BLOCK_REWARD / 8));

        let after = execute(
            &chain,
            InMemoryDB::default(),
            &block(7_000_000, vec![ommer(6_999_999, uncle)], vec![]),
        );
        assert_eq!(balance(&after, MINER), winner_reward_by_era(1) + uncle_inclusion_bonus(1));
        assert_eq!(balance(&after, uncle), uncle_inclusion_bonus(1));
    }

    #[test]
    fn a_block_with_uncles_consensus_rejects_executes() {
        // Three uncles, one nine blocks deep: execution runs before post-execution rejects them.
        let uncles = [0xa1, 0xa2, 0xa3].map(Address::repeat_byte);
        let ommers = vec![ommer(91, uncles[0]), ommer(99, uncles[1]), ommer(98, uncles[2])];
        let output = execute(&CLASSIC, InMemoryDB::default(), &block(100, ommers, vec![]));
        let bonus = uncle_inclusion_bonus(0) * U256::from(3);
        assert_eq!(balance(&output, MINER), U256::from(BASE_BLOCK_REWARD) + bonus);
        assert_eq!(balance(&output, uncles[0]), uncle_reward(0, 100, 91));
        assert_eq!(balance(&output, uncles[1]), U256::from(7 * BASE_BLOCK_REWARD / 8));
    }

    #[test]
    fn rewards_add_to_existing_balances_and_merge_per_account() {
        let mut db = InMemoryDB::default();
        db.insert_account_info(&MINER, AccountInfo::default().with_balance(U256::from(7)));
        // The miner also mined the uncle, so both rewards land on one account.
        let output =
            execute(&CLASSIC, db, &block(7_000_000, vec![ommer(6_999_999, MINER)], vec![]));
        let uncle = uncle_reward(1, 7_000_000, 6_999_999);
        let rewards = winner_reward_by_era(1) + uncle_inclusion_bonus(1) + uncle;
        assert_eq!(balance(&output, MINER), U256::from(7) + rewards);
    }

    #[test]
    fn dao_fork_block_is_an_ordinary_block() {
        // An end-to-end check of the fork schedule: `CLASSIC` has no `Dao` fork, so the DAO
        // accounts are left alone. The rules override is guarded by the reward tests above.
        let mut db = InMemoryDB::default();
        let dao = DAO_HARDFORK_ACCOUNTS[0];
        db.insert_account_info(&dao, AccountInfo::default().with_balance(U256::from(1_000)));
        let output = execute(&CLASSIC, db, &block(1_920_000, vec![], vec![]));
        assert!(output.state.account(&dao).is_none());
        assert!(output.state.account(&DAO_HARDFORK_BENEFICIARY).is_none());
        assert_eq!(balance(&output, MINER), U256::from(BASE_BLOCK_REWARD));
    }

    #[test]
    fn state_hook_streams_the_rewards() {
        let (tx, rx) = mpsc::channel();
        let block = block(
            1,
            vec![ommer(0, address!("0x000000000000000000000000000000000000a001"))],
            vec![],
        );
        let config = EtcEvmConfig::new(MORDOR.clone());
        let plain = config.batch_executor(InMemoryDB::default()).execute(&block).unwrap();
        let hooked = config
            .batch_executor(InMemoryDB::default())
            .execute_with_state_hook(&block, move |update| tx.send(update).unwrap())
            .unwrap();
        assert_eq!(plain, hooked);
        let mut streamed: Vec<_> = rx
            .try_iter()
            .flat_map(|update| update.accounts)
            .map(|account| (account.address, account.current.unwrap().balance))
            .collect();
        streamed.sort_unstable();
        let mut expected: Vec<_> = plain
            .state
            .state
            .iter()
            .map(|(a, acc)| (*a, acc.info.as_ref().unwrap().balance))
            .collect();
        expected.sort_unstable();
        assert_eq!(streamed, expected);
        assert_eq!(streamed.len(), 2);
    }

    /// A call to a contract that makes a zero-value `CALL` to the nonexistent [`TOUCHED`].
    fn touch_block(number: u64, chain_id: Option<u64>) -> (InMemoryDB, RecoveredBlock<Block>) {
        let mut db = InMemoryDB::default();
        db.insert_account_info(
            &SENDER,
            AccountInfo::default().with_balance(U256::from(1_000_000_000_000_000_000u128)),
        );
        // PUSH1 0 x5, PUSH20 TOUCHED, GAS, CALL, POP, STOP.
        let mut code = vec![0x60, 0, 0x60, 0, 0x60, 0, 0x60, 0, 0x60, 0, 0x73];
        code.extend_from_slice(TOUCHED.as_slice());
        code.extend_from_slice(&[0x5a, 0xf1, 0x50, 0x00]);
        db.insert_account_info(
            &CONTRACT,
            AccountInfo::default().with_nonce(1).with_code(Bytecode::new_raw(Bytes::from(code))),
        );
        let tx = TxLegacy {
            chain_id,
            gas_price: 1,
            gas_limit: 100_000,
            to: TxKind::Call(CONTRACT),
            ..Default::default()
        }
        .into_signed(Signature::test_signature());
        (db, block(number, vec![], vec![TransactionSigned::Legacy(tx)]))
    }

    #[test]
    fn die_hard_keeps_touched_empty_accounts_and_atlantis_deletes_them() {
        // Die Hard has EIP-155 but not EIP-161: the touched account materializes as empty.
        let (db, block) = touch_block(3_000_000, Some(61));
        let output = execute(&CLASSIC, db, &block);
        assert!(output.result.receipts[0].success);
        let touched = output.state.account(&TOUCHED).expect("materialized");
        assert_eq!(touched.info.as_ref().unwrap().balance, U256::ZERO);

        // The same block under Atlantis rules leaves no trace of the account.
        let (db, block) = touch_block(8_772_000, Some(61));
        let output = execute(&CLASSIC, db, &block);
        assert!(output.result.receipts[0].success);
        assert!(output.state.account(&TOUCHED).is_none_or(|a| a.info.is_none()));
    }

    #[test]
    fn eip155_replay_protection_rejects_foreign_chain_ids() {
        let (db, block) = touch_block(3_000_000, Some(1));
        let error =
            EtcEvmConfig::new(CLASSIC.clone()).batch_executor(db).execute(&block).unwrap_err();
        let error = handler_error(&error);
        assert_matches!(error, HandlerError::InvalidChainId { expected: 61, got: 1 }, "{error}");
    }

    #[test]
    fn fee_market_transactions_are_invalid_even_on_spiral() {
        let (db, _) = touch_block(19_250_000, Some(61));
        let tx = TxEip1559 {
            chain_id: 61,
            gas_limit: 100_000,
            max_fee_per_gas: 1,
            to: TxKind::Call(CONTRACT),
            ..Default::default()
        }
        .into_signed(Signature::test_signature());
        let block = block(19_250_000, vec![], vec![TransactionSigned::Eip1559(tx)]);
        let error =
            EtcEvmConfig::new(CLASSIC.clone()).batch_executor(db).execute(&block).unwrap_err();
        let error = handler_error(&error);
        assert_matches!(error, HandlerError::UnsupportedTransactionType(2), "{error}");
    }
}

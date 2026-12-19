//! Failures expected from a known limit of Retc or of a dependency, found from the fixture alone,
//! for the block or entry that has the cause. It still runs and must fail in exactly that way;
//! passing or failing otherwise fails the test, so a fix of the cause shows up as a failure to
//! clean up. The checks after it run wherever they still mean something.

use crate::exec::{handler_error, Failure, Rejection};
use alloy_eips::eip2718::Eip2718Error;
use alloy_primitives::{Address, U256};
use ef_tests::models::Account;
use evm2::registry::HandlerError;
use std::{
    collections::BTreeMap,
    io::Write,
    path::{Path, PathBuf},
    sync::Mutex,
};

/// The `expectException` of a block with an invalid receipts root.
pub const INVALID_RECEIPTS_ROOT: &str = "BlockException.INVALID_RECEIPTS_ROOT";

/// The exception of a transaction with another chain id.
pub const INVALID_CHAINID: &str = "TransactionException.INVALID_CHAINID";

/// A failure a case is expected to have.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum KnownFailure {
    /// An invalid receipts root before Atlantis is accepted: those receipts commit to
    /// per-transaction state roots that Reth does not compute (`docs/architecture/README.md`).
    ReceiptsRootBeforeAtlantis,
    /// A creation over an account with storage, nonce 0 and no code: evm2 drops the old storage
    /// but does not report the wipe, so the state root differs
    /// (<https://github.com/alloy-rs/evm2/issues/1288>).
    StorageDroppedOnCreation,
    /// A gas price above 2^128, which alloy's transaction types cannot hold: refused when
    /// decoding instead of for lack of funds, which no balance on Ethereum Classic could cover.
    GasPriceAboveU128,
    /// A set code transaction with an empty authorization list and another chain id: evm2
    /// refuses the empty list before it checks the chain id, the reason the fixtures name.
    EmptyAuthorizationListBeforeChainId,
}

impl KnownFailure {
    /// Whether `failure` is exactly this known failure.
    pub fn is_confirmed_by(self, failure: &Failure) -> bool {
        match (self, failure) {
            // The block is accepted where the fixture expects the receipts root to refuse it.
            (Self::ReceiptsRootBeforeAtlantis, Failure::Accepted(expected)) => {
                expected == INVALID_RECEIPTS_ROOT
            }
            // The state root differs, and wiping the storage gives the fixture's.
            (Self::StorageDroppedOnCreation, Failure::StateRoot(mismatch)) => {
                mismatch.if_wiped == Some(mismatch.expected)
            }
            // Refused for an overflow when decoding, where the fixture expects a lack of funds.
            (
                Self::GasPriceAboveU128,
                Failure::Refused(
                    Some(expected),
                    Rejection::Decode(Eip2718Error::RlpError(alloy_rlp::Error::Overflow)),
                ),
            ) => expected
                .split('|')
                .any(|name| name == "TransactionException.INSUFFICIENT_ACCOUNT_FUNDS"),
            // Refused for the empty list, where the fixture expects the chain id.
            (
                Self::EmptyAuthorizationListBeforeChainId,
                Failure::Refused(Some(expected), Rejection::Execution(err)),
            ) => {
                matches!(handler_error(err), Some(HandlerError::EmptyAuthorizationList)) &&
                    expected.split('|').any(|name| name == INVALID_CHAINID)
            }
            _ => false,
        }
    }

    /// The reason, as the run reports it.
    pub const fn reason(self) -> &'static str {
        match self {
            Self::ReceiptsRootBeforeAtlantis => "invalid receipts root accepted before Atlantis",
            Self::StorageDroppedOnCreation => "state root mismatch from evm2 dropping storage",
            Self::GasPriceAboveU128 => "gas price above 2^128 refused at decoding",
            Self::EmptyAuthorizationListBeforeChainId => {
                "empty authorization list refused before the chain id"
            }
        }
    }

    /// Holds the outcome of a block or entry to its known failure `known`, if any: the value of
    /// one without, `None` when `known` is confirmed.
    pub fn check<T>(known: Option<Self>, outcome: Result<T, Failure>) -> Result<Option<T>, String> {
        match (known, outcome) {
            (None, outcome) => outcome.map(Some).map_err(|failure| failure.to_string()),
            (Some(known), Err(failure)) if known.is_confirmed_by(&failure) => Ok(None),
            (Some(known), outcome) => Err(known.unconfirmed(match outcome {
                Ok(_) => "it passed".to_string(),
                Err(failure) => format!("it failed otherwise: {failure}"),
            })),
        }
    }

    /// The error of a known failure that did not happen as expected.
    pub fn unconfirmed(self, outcome: impl std::fmt::Display) -> String {
        format!("expected the failure of a known cause ({}), but {outcome}", self.reason())
    }
}

/// The accounts of `pre` with storage, nonce 0 and no code, one a creation can land on, that
/// lose a slot by the final state `post`.
pub fn dropped_storage(
    pre: &BTreeMap<Address, Account>,
    post: &BTreeMap<Address, Account>,
) -> Vec<Address> {
    pre.iter()
        .filter(|(address, pre)| {
            pre.nonce.is_zero() &&
                pre.code.is_empty() &&
                post.get(*address).is_some_and(|post| {
                    pre.storage.iter().any(|(slot, value)| {
                        !value.is_zero() && post.storage.get(slot).is_none_or(U256::is_zero)
                    })
                })
        })
        .map(|(address, _)| *address)
        .collect()
}

/// Whether a set code transaction has an empty authorization list and a chain id other than
/// `chain_id`, and is expected to be refused for the chain id.
pub fn empty_authorizations_on_another_chain(
    authorizations: Option<usize>,
    tx_chain_id: Option<U256>,
    chain_id: u64,
    expected: Option<&str>,
) -> bool {
    authorizations == Some(0) &&
        tx_chain_id.is_some_and(|id| id != U256::from(chain_id)) &&
        expected.is_some_and(|expected| expected.split('|').any(|name| name == INVALID_CHAINID))
}

/// Whether `expected` names the overflow of a price, which a decoding overflow explains.
pub fn names_price_overflow(expected: Option<&str>) -> bool {
    expected.is_some_and(|expected| {
        expected.split('|').any(|name| {
            matches!(
                name,
                "TransactionException.GASPRICE_OVERFLOW" | "TransactionException.PRIORITY_OVERFLOW"
            )
        })
    })
}

/// Whether a gas price exceeds `u128::MAX`.
pub fn above_u128(prices: impl IntoIterator<Item = Option<U256>>) -> bool {
    prices.into_iter().flatten().any(|price| price > U256::from(u128::MAX))
}

/// The known failures confirmed so far, by fixture file.
static CONFIRMED: Mutex<Vec<(PathBuf, KnownFailure)>> = Mutex::new(Vec::new());

/// Records the known failures the file `path` confirmed.
pub fn record(path: &Path, confirmed: impl IntoIterator<Item = KnownFailure>) {
    let confirmed = confirmed.into_iter().map(|known| (path.to_path_buf(), known));
    CONFIRMED.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).extend(confirmed);
}

/// Prints how many cases of each known failure the fixtures under `directory` confirmed.
pub fn report(name: &str, directory: &Path) {
    let confirmed = CONFIRMED.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut counts: BTreeMap<KnownFailure, usize> = BTreeMap::new();
    for (_, known) in confirmed.iter().filter(|(path, _)| path.starts_with(directory)) {
        *counts.entry(*known).or_default() += 1;
    }
    // To the stream itself, which the capture of a passing test does not hide.
    let mut stderr = std::io::stderr().lock();
    for (known, count) in counts {
        let _ = writeln!(stderr, "{name}: {count} expected failures: {}", known.reason());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::StateRootMismatch;
    use alloy_primitives::B256;

    #[test]
    fn a_known_failure_is_confirmed_only_by_its_own_failure() {
        let receipts = KnownFailure::ReceiptsRootBeforeAtlantis;
        assert!(receipts.is_confirmed_by(&Failure::Accepted(INVALID_RECEIPTS_ROOT.into())));
        assert!(!receipts
            .is_confirmed_by(&Failure::Accepted("BlockException.INVALID_STATE_ROOT".into())));

        let storage = KnownFailure::StorageDroppedOnCreation;
        let mismatch = |if_wiped| StateRootMismatch {
            computed: B256::with_last_byte(1),
            expected: B256::with_last_byte(2),
            if_wiped,
        };
        assert!(
            storage.is_confirmed_by(&Failure::StateRoot(mismatch(Some(B256::with_last_byte(2)))))
        );
        assert!(
            !storage.is_confirmed_by(&Failure::StateRoot(mismatch(Some(B256::with_last_byte(3)))))
        );
        assert!(!storage.is_confirmed_by(&Failure::StateRoot(mismatch(None))));

        let price = KnownFailure::GasPriceAboveU128;
        let refused = |expected: &str, err| {
            Failure::Refused(Some(expected.into()), Rejection::Decode(Eip2718Error::RlpError(err)))
        };
        let funds = "TransactionException.INSUFFICIENT_ACCOUNT_FUNDS";
        assert!(price.is_confirmed_by(&refused(funds, alloy_rlp::Error::Overflow)));
        assert!(!price.is_confirmed_by(&refused(funds, alloy_rlp::Error::InputTooShort)));
        assert!(!price.is_confirmed_by(&refused(
            "TransactionException.INTRINSIC_GAS_TOO_LOW",
            alloy_rlp::Error::Overflow
        )));

        let order = KnownFailure::EmptyAuthorizationListBeforeChainId;
        let executed = |expected: &str, error: HandlerError| {
            let error = evm2::block::BlockValidationError::other(error);
            let error = evm2::block::BlockExecutionError::Validation(error);
            Failure::Refused(Some(expected.into()), Rejection::Execution(error))
        };
        let empty = HandlerError::EmptyAuthorizationList;
        assert!(order.is_confirmed_by(&executed(INVALID_CHAINID, empty)));
        assert!(!order.is_confirmed_by(&executed(INVALID_CHAINID, HandlerError::MissingChainId)));
        assert!(!order.is_confirmed_by(&executed(
            "TransactionException.TYPE_4_EMPTY_AUTHORIZATION_LIST",
            HandlerError::EmptyAuthorizationList
        )));
        let other = Some(U256::from(62));
        assert!(empty_authorizations_on_another_chain(Some(0), other, 61, Some(INVALID_CHAINID)));
        assert!(!empty_authorizations_on_another_chain(Some(1), other, 61, Some(INVALID_CHAINID)));
        let own = Some(U256::from(61));
        assert!(!empty_authorizations_on_another_chain(Some(0), own, 61, Some(INVALID_CHAINID)));
        assert!(!empty_authorizations_on_another_chain(Some(0), other, 61, None));
    }

    #[test]
    fn a_dropped_slot_of_an_account_without_nonce_and_code_is_found() {
        let account = |nonce: u64, code: &[u8], storage: &[(u64, u64)]| Account {
            nonce: U256::from(nonce),
            code: code.to_vec().into(),
            storage: storage.iter().map(|(k, v)| (U256::from(*k), U256::from(*v))).collect(),
            ..Default::default()
        };
        let at = |account| BTreeMap::from([(Address::with_last_byte(1), account)]);
        let dropped = |pre, post| !dropped_storage(&at(pre), &at(post)).is_empty();
        // The slot is gone, or zero, in the final state.
        assert!(dropped(account(0, &[], &[(1, 2)]), account(0, &[], &[])));
        assert!(dropped(account(0, &[], &[(1, 2)]), account(0, &[], &[(1, 0)])));
        // The slot is kept or changed, or the account is not one a creation can land on.
        assert!(!dropped(account(0, &[], &[(1, 2)]), account(0, &[], &[(1, 3)])));
        assert!(!dropped(account(1, &[], &[(1, 2)]), account(0, &[], &[])));
        assert!(!dropped(account(0, &[0x60], &[(1, 2)]), account(0, &[], &[])));
    }
}

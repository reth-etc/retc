//! A transaction through the rules of a Retc node (decoding, sender recovery, `EtcEvmConfig`'s
//! block executor without the miner reward, `EtcConsensus`' content rules), the reasons a
//! transaction or block is refused, and the fixtures' names for them.

use alloy_consensus::{
    crypto::RecoveryError, Eip658Value, Header, ReceiptEnvelope, ReceiptWithBloom, Signed,
    TxEip1559, TxEip2930, TxEip4844, TxEip7702, TxLegacy, TxReceipt, EMPTY_OMMER_ROOT_HASH,
};
use alloy_eips::eip2718::{Decodable2718, Eip2718Error, Encodable2718};
use alloy_primitives::{keccak256, Address, Bloom, Bytes, Log, B256, U256};
use etc_chainspec::EtcChainSpec;
use etc_consensus::{
    uncles::UncleError, EtcConsensus, EtcConsensusError, RequiredBlocks, SealCheckPolicy,
};
use etc_evm::EtcEvmConfig;
use evm2::{
    block::{BlockExecutionError, BlockExecutionResult, BlockValidationError},
    bytecode::Bytecode,
    evm::{AccountInfo, InMemoryDB},
    registry::HandlerError,
};
use reth_chainspec::EthereumHardforks;
use reth_consensus::{ConsensusError, FullConsensus};
use reth_ethereum_primitives::{Block, BlockBody, Receipt, TransactionSigned};
use reth_evm::{execute::BlockExecutor, ConfigureEvm};
use reth_primitives_traits::{Recovered, RecoveredBlock, SealedBlock, SignedTransaction};
use reth_trie_common::{
    bundle_state::BundleState,
    root::{state_root_unhashed, storage_root_unhashed},
    TrieAccount,
};
use serde::{de::IgnoredAny, Deserialize};
use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    sync::{Arc, LazyLock, Mutex},
};

use crate::Network;

/// An account as the state trie holds it; a slot of zero is absent.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Account {
    /// Balance.
    pub balance: U256,
    /// Nonce.
    pub nonce: u64,
    /// Code.
    pub code: Bytes,
    /// Storage, without zero values.
    pub storage: BTreeMap<U256, U256>,
}

/// The accounts of a state.
pub type State = BTreeMap<Address, Account>;

/// The accounts of a fixture state, with no zero slot.
pub fn state(fixture: &BTreeMap<Address, ef_tests::models::Account>) -> Result<State, String> {
    fixture
        .iter()
        .map(|(address, account)| {
            let nonce = u64::try_from(account.nonce)
                .map_err(|_| format!("the nonce of {address} does not fit in 64 bits"))?;
            let storage =
                account.storage.iter().filter(|(_, v)| !v.is_zero()).map(|(k, v)| (*k, *v));
            let account = Account {
                balance: account.balance,
                nonce,
                code: account.code.clone(),
                storage: storage.collect(),
            };
            Ok((*address, account))
        })
        .collect()
}

/// The block a transaction runs in.
#[derive(Debug, Clone)]
pub struct BlockEnv {
    /// Block number.
    pub number: u64,
    /// The miner, who gets the fees.
    pub coinbase: Address,
    /// Difficulty.
    pub difficulty: U256,
    /// Gas limit.
    pub gas_limit: u64,
    /// Timestamp.
    pub timestamp: u64,
    /// Base fee, from Wasp.
    pub base_fee: Option<u64>,
}

/// The state root computed for a block or transaction is not the expected one. `if_wiped` is the
/// root had the storage of the accounts a creation landed on been wiped (`KnownFailure`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateRootMismatch {
    /// The computed root.
    pub computed: B256,
    /// The fixture's root.
    pub expected: B256,
    /// The computed root with those accounts' storage wiped, if there are such accounts.
    pub if_wiped: Option<B256>,
}

impl fmt::Display for StateRootMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "state root {}, the fixture's is {}", self.computed, self.expected)?;
        match self.if_wiped {
            Some(root) => write!(f, " ({root} with the storage wipe)"),
            None => Ok(()),
        }
    }
}

/// Why a transaction or a block is refused.
#[derive(Debug)]
pub enum Rejection {
    /// The bytes do not decode: the error of the transaction's own type when there is one.
    Decode(Eip2718Error),
    /// The header of a block does not decode: a field in the wrong place or of the wrong size.
    HeaderDecode(alloy_rlp::Error),
    /// A set code transaction that does not decode for a fault of its own kind.
    SetCode {
        /// Where it fails.
        fault: SetCodeFault,
        /// The decoding error.
        error: Eip2718Error,
    },
    /// The signature recovers to no sender.
    Recovery(RecoveryError),
    /// The EVM or the block executor refused it.
    Execution(BlockExecutionError),
    /// A consensus rule refused it.
    Consensus(ConsensusError),
    /// The state root of the block is not its header's.
    StateRoot(StateRootMismatch),
    /// The test database failed; explains no exception.
    Other(String),
}

impl fmt::Display for Rejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Decode(err) => write!(f, "decoding failed: {err:?}"),
            Self::HeaderDecode(err) => write!(f, "the header does not decode: {err:?}"),
            Self::SetCode { fault, error } => {
                write!(f, "decoding the set code transaction failed ({fault:?}): {error:?}")
            }
            Self::Recovery(err) => write!(f, "sender recovery failed: {err}"),
            Self::Execution(err) => write!(f, "execution refused it: {err}"),
            Self::Consensus(err) => write!(f, "the consensus refused it: {err}"),
            Self::StateRoot(err) => err.fmt(f),
            Self::Other(err) => f.write_str(err),
        }
    }
}

impl Rejection {
    /// Whether `expected`, the exception a fixture names (several joined by `|` when clients
    /// report it differently), is the reason of this rejection.
    pub fn is_explained_by(&self, expected: &str) -> bool {
        expected.split('|').any(|name| {
            if let Some(name) = name.strip_prefix("TransactionException.") {
                self.is_transaction_exception(name)
            } else if let Some(name) = name.strip_prefix("BlockException.") {
                match self {
                    Self::Consensus(err) => block_exception(err, name),
                    Self::StateRoot(_) => name == "INVALID_STATE_ROOT",
                    Self::HeaderDecode(_) => name == "INCORRECT_BLOCK_FORMAT",
                    _ => false,
                }
            } else {
                false
            }
        })
    }

    fn is_transaction_exception(&self, name: &str) -> bool {
        match self {
            Self::Decode(err) => decoding_exception(err, name),
            Self::SetCode { fault, .. } => {
                name == match fault {
                    SetCodeFault::Creation => "TYPE_4_TX_CONTRACT_CREATION",
                    SetCodeFault::AuthorizationFormat => "TYPE_4_INVALID_AUTHORIZATION_FORMAT",
                    SetCodeFault::AuthoritySignature => "TYPE_4_INVALID_AUTHORITY_SIGNATURE",
                }
            }
            Self::Recovery(_) => name == "INVALID_SIGNATURE_VRS",
            Self::Execution(BlockExecutionError::Validation(
                BlockValidationError::TransactionGasLimitMoreThanAvailableBlockGas { .. },
            )) => name == "GAS_ALLOWANCE_EXCEEDED",
            Self::Execution(err) => handler_error(err).and_then(evm_exception) == Some(name),
            Self::Consensus(ConsensusError::Other(err)) => {
                match err.downcast_ref::<EtcConsensusError>() {
                    Some(EtcConsensusError::HighSSignature { .. }) => {
                        name == "INVALID_SIGNATURE_VRS"
                    }
                    Some(EtcConsensusError::ProtectedTransactionBeforeDieHard { .. }) => {
                        matches!(name, "INVALID_CHAINID" | "INVALID_SIGNATURE_VRS")
                    }
                    _ => false,
                }
            }
            Self::Consensus(_) | Self::StateRoot(_) | Self::HeaderDecode(_) | Self::Other(_) => {
                false
            }
        }
    }
}

/// Whether a decoding error is the exception `name`: an RLP error stands for the exceptions of
/// its kind, not for which field it is in, which the error does not say.
fn decoding_exception(err: &Eip2718Error, name: &str) -> bool {
    use alloy_rlp::Error as Rlp;
    match err {
        Eip2718Error::UnexpectedType(_) => name == "TYPE_NOT_SUPPORTED",
        Eip2718Error::RlpError(err) => match err {
            Rlp::InputTooShort => matches!(name, "RLP_ERROR_EOF" | "RLP_TOO_FEW_ELEMENTS"),
            Rlp::ListLengthMismatch { .. } => {
                matches!(name, "RLP_ERROR_SIZE" | "RLP_TOO_MANY_ELEMENTS")
            }
            Rlp::UnexpectedLength => {
                matches!(name, "RLP_ERROR_SIZE" | "ADDRESS_TOO_LONG" | "ADDRESS_TOO_SHORT")
            }
            // A leading zero, in a value or a length: alloy's error does not say which (a size
            // prefix with one is a `LeadingZero`, a nonce size a `NonCanonicalSingleByte`).
            Rlp::LeadingZero | Rlp::NonCanonicalSingleByte | Rlp::NonCanonicalSize => matches!(
                name,
                "RLP_LEADING_ZEROS_NONCE" |
                    "RLP_LEADING_ZEROS_GASPRICE" |
                    "RLP_LEADING_ZEROS_GASLIMIT" |
                    "RLP_LEADING_ZEROS_VALUE" |
                    "RLP_LEADING_ZEROS_V" |
                    "RLP_LEADING_ZEROS_R" |
                    "RLP_LEADING_ZEROS_S" |
                    "RLP_LEADING_ZEROS_NONCE_SIZE" |
                    "RLP_LEADING_ZEROS_DATA_SIZE" |
                    "RLP_ERROR_SIZE_LEADING_ZEROS"
            ),
            // A field that is a list, and a transaction that is not one.
            Rlp::UnexpectedList => matches!(
                name,
                "RLP_INVALID_NONCE" |
                    "RLP_INVALID_GASLIMIT" |
                    "RLP_INVALID_TO" |
                    "RLP_INVALID_VALUE" |
                    "RLP_INVALID_DATA" |
                    "RLP_INVALID_SIGNATURE_R" |
                    "RLP_INVALID_SIGNATURE_S"
            ),
            Rlp::UnexpectedString => name == "RLP_INVALID_HEADER",
            Rlp::Overflow => matches!(
                name,
                "VALUE_OVERFLOW" |
                    "NONCE_OVERFLOW" |
                    "GASPRICE_OVERFLOW" |
                    "PRIORITY_OVERFLOW" |
                    "RLP_INVALID_NONCE" |
                    "RLP_INVALID_SIGNATURE_R" |
                    "RLP_INVALID_SIGNATURE_S"
            ),
            Rlp::Custom("invalid parity value" | "invalid bool value, must be 0 or 1") => {
                name == "INVALID_SIGNATURE_VRS"
            }
            _ => false,
        },
        _ => false,
    }
}

/// Whether a consensus error is the block exception `name`. An uncle header that breaks a header
/// rule is named by that rule.
fn block_exception(err: &ConsensusError, name: &str) -> bool {
    let expected = match err {
        ConsensusError::ExtraDataExceedsMax { .. } => "EXTRA_DATA_TOO_BIG",
        ConsensusError::ParentBlockNumberMismatch { .. } => "INVALID_BLOCK_NUMBER",
        ConsensusError::TimestampIsInPast { .. } => "INVALID_BLOCK_TIMESTAMP_OLDER_THAN_PARENT",
        ConsensusError::GasLimitInvalidIncrease { .. } |
        ConsensusError::GasLimitInvalidDecrease { .. } |
        ConsensusError::GasLimitInvalidMinimum { .. } |
        ConsensusError::HeaderGasLimitExceedsMax { .. } => "INVALID_GASLIMIT",
        ConsensusError::BlockGasUsed { .. } => "INVALID_GAS_USED",
        ConsensusError::HeaderGasUsedExceedsGasLimit { .. } => "INVALID_GAS_USED_ABOVE_LIMIT",
        ConsensusError::BodyBloomLogDiff(_) => "INVALID_LOG_BLOOM",
        ConsensusError::BodyReceiptRootDiff(_) => "INVALID_RECEIPTS_ROOT",
        ConsensusError::BodyTransactionRootDiff(_) => "INVALID_TRANSACTIONS_ROOT",
        ConsensusError::BodyOmmersHashDiff(_) => "INVALID_UNCLES_HASH",
        ConsensusError::ParentHashMismatch(_) | ConsensusError::ParentUnknown { .. } => {
            "UNKNOWN_PARENT"
        }
        ConsensusError::BaseFeeDiff(_) => "INVALID_BASEFEE_PER_GAS",
        ConsensusError::BaseFeeMissing |
        ConsensusError::WithdrawalsRootUnexpected |
        ConsensusError::BodyWithdrawalsUnexpected |
        ConsensusError::BlobGasUsedUnexpected |
        ConsensusError::ExcessBlobGasUnexpected |
        ConsensusError::ParentBeaconBlockRootUnexpected |
        ConsensusError::RequestsHashUnexpected |
        ConsensusError::BlockAccessListHashUnexpected |
        ConsensusError::SlotNumberUnexpected => "INCORRECT_BLOCK_FORMAT",
        ConsensusError::Other(err) => match err.downcast_ref::<EtcConsensusError>() {
            // An uncle whose parent is an ancestor of another number has an incorrect parent.
            Some(EtcConsensusError::UncleHeader { source, .. }) => {
                return block_exception(source, name) ||
                    (matches!(**source, ConsensusError::ParentBlockNumberMismatch { .. }) &&
                        name == "UNCLE_PARENT_INCORRECT")
            }
            Some(
                EtcConsensusError::DifficultyMismatch { .. } | EtcConsensusError::ZeroDifficulty,
            ) => "INVALID_DIFFICULTY",
            Some(EtcConsensusError::Uncle(err)) => return uncle_exception(err, name),
            Some(EtcConsensusError::BaseFeeUnexpected) => "INCORRECT_BLOCK_FORMAT",
            _ => return false,
        },
        _ => return false,
    };
    name == expected
}

/// Whether a refused uncle is the block exception `name`.
fn uncle_exception(err: &UncleError, name: &str) -> bool {
    match err {
        UncleError::TooMany { .. } => name == "TOO_MANY_UNCLES",
        // An uncle as high as the block, or too old, has no parent among the block's recent
        // ancestors: the fixtures name it so (`ommer_is_sibling`, `ommer_too_old`).
        UncleError::InvalidDepth { .. } => {
            matches!(name, "INVALID_BLOCK_NUMBER" | "UNCLE_PARENT_INCORRECT")
        }
        UncleError::Duplicate { .. } => matches!(name, "UNCLE_IN_CHAIN" | "UNCLE_IS_BROTHER"),
        UncleError::IsAncestor { .. } => name == "UNCLE_IS_ANCESTOR",
        UncleError::Dangling { .. } => {
            matches!(name, "UNCLE_PARENT_INCORRECT" | "UNCLE_UNKNOWN_PARENT")
        }
    }
}

pub(crate) fn handler_error(err: &BlockExecutionError) -> Option<&HandlerError> {
    match err {
        BlockExecutionError::Validation(BlockValidationError::InvalidTx { error, .. }) => {
            error.as_any().downcast_ref::<HandlerError>()
        }
        BlockExecutionError::Validation(BlockValidationError::Other(err)) => {
            err.downcast_ref::<HandlerError>()
        }
        _ => None,
    }
}

/// The fixtures' name of the exception a refusal of the EVM is.
fn evm_exception(err: &HandlerError) -> Option<&'static str> {
    Some(match err {
        HandlerError::UnsupportedTransactionType(1) => "TYPE_1_TX_PRE_FORK",
        HandlerError::UnsupportedTransactionType(2) => "TYPE_2_TX_PRE_FORK",
        HandlerError::UnsupportedTransactionType(3) => "TYPE_3_TX_PRE_FORK",
        HandlerError::UnsupportedTransactionType(4) => "TYPE_4_TX_PRE_FORK",
        HandlerError::InvalidNonce { expected, got } if got < expected => "NONCE_MISMATCH_TOO_LOW",
        HandlerError::InvalidNonce { .. } => "NONCE_MISMATCH_TOO_HIGH",
        HandlerError::InvalidChainId { .. } | HandlerError::MissingChainId => "INVALID_CHAINID",
        HandlerError::IntrinsicGasTooLow { .. } => "INTRINSIC_GAS_TOO_LOW",
        HandlerError::InsufficientFunds { .. } => "INSUFFICIENT_ACCOUNT_FUNDS",
        HandlerError::RejectCallerWithCode => "SENDER_NOT_EOA",
        HandlerError::NonceOverflow => "NONCE_IS_MAX",
        HandlerError::CreateInitCodeSizeLimit { .. } => "INITCODE_SIZE_EXCEEDED",
        HandlerError::PriorityFeeGreaterThanMaxFee => "PRIORITY_GREATER_THAN_MAX_FEE_PER_GAS",
        HandlerError::EmptyAuthorizationList => "TYPE_4_EMPTY_AUTHORIZATION_LIST",
        _ => return None,
    })
}

/// How an outcome differs from what the fixture expects.
#[derive(Debug)]
pub enum Failure {
    /// Accepted, but the fixture expects this exception.
    Accepted(String),
    /// Refused, but the fixture expects it to run (`None`) or another exception.
    Refused(Option<String>, Rejection),
    /// It ran, and left another state root.
    StateRoot(StateRootMismatch),
    /// It ran, and another field of the result differs.
    Differs(String),
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Accepted(expected) => write!(f, "expected {expected}, but it was accepted"),
            Self::Refused(Some(expected), rejection) => {
                write!(f, "expected {expected}, but {rejection}")
            }
            Self::Refused(None, rejection) => {
                write!(f, "expected it to be accepted, but {rejection}")
            }
            Self::StateRoot(mismatch) => mismatch.fmt(f),
            Self::Differs(message) => f.write_str(message),
        }
    }
}

/// Holds `outcome` to the fixture's `expected` exception: the accepted value when none is
/// expected, `None` when the expected one refused it.
pub fn expect<T>(
    outcome: Result<T, Rejection>,
    expected: Option<&str>,
) -> Result<Option<T>, Failure> {
    match (outcome, expected) {
        (Ok(value), None) => Ok(Some(value)),
        (Err(rejection), Some(expected)) if rejection.is_explained_by(expected) => Ok(None),
        (Ok(_), Some(expected)) => Err(Failure::Accepted(expected.to_string())),
        (Err(rejection), expected) => {
            Err(Failure::Refused(expected.map(str::to_string), rejection))
        }
    }
}

/// Decodes `bytes` as a transaction of a block of `network` at `number` and recovers its sender:
/// any `s` is valid before Homestead, and from then on a high one is refused.
pub fn decode(
    network: Network,
    number: u64,
    bytes: &[u8],
) -> Result<Recovered<TransactionSigned>, Rejection> {
    let transaction = decode_transaction(bytes)?;
    let homestead = network.chain_spec().is_homestead_active_at_block(number);
    let sender =
        if homestead { transaction.try_recover() } else { transaction.try_recover_unchecked() }
            .map_err(Rejection::Recovery)?;
    Ok(Recovered::new_unchecked(transaction, sender))
}

/// Decodes a transaction. The envelope reports any failure of a legacy one as an unexpected
/// type, so a failure is decoded again with the transaction's own type for the actual error.
pub fn decode_transaction(bytes: &[u8]) -> Result<TransactionSigned, Rejection> {
    TransactionSigned::decode_2718_exact(bytes).map_err(|err| {
        let own = match bytes.first() {
            Some(0x80..) => Signed::<TxLegacy>::decode_2718_exact(bytes).err(),
            Some(1) => Signed::<TxEip2930>::decode_2718_exact(bytes).err(),
            Some(2) => Signed::<TxEip1559>::decode_2718_exact(bytes).err(),
            Some(3) => Signed::<TxEip4844>::decode_2718_exact(bytes).err(),
            Some(4) => Signed::<TxEip7702>::decode_2718_exact(bytes).err(),
            _ => None,
        };
        let error = own.unwrap_or(err);
        match set_code_fault(bytes) {
            Some(fault) => Rejection::SetCode { fault, error },
            None => Rejection::Decode(error),
        }
    })
}

/// The decoding error of the header of the block `rlp`, if the block is a list whose first item
/// does not decode as a header.
pub fn header_error(mut rlp: &[u8]) -> Option<alloy_rlp::Error> {
    use alloy_rlp::{Decodable, Header as Item};
    Item::decode(&mut rlp).ok().filter(|item| item.list)?;
    Header::decode(&mut rlp).err()
}

/// Where a set code transaction that does not decode fails, as the fixtures name it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetCodeFault {
    /// It has no recipient.
    Creation,
    /// Its authorization list, or the framing of the transaction around it, is malformed.
    AuthorizationFormat,
    /// A well-formed authorization tuple has a signature that does not decode.
    AuthoritySignature,
}

/// The fault of a set code transaction that does not decode, when its fields before the recipient
/// decode; `None` when the fault is its own signature's, or not one of [`SetCodeFault`].
fn set_code_fault(bytes: &[u8]) -> Option<SetCodeFault> {
    use alloy_eips::eip2930::AccessList;
    use alloy_rlp::{Decodable, Header as Item, EMPTY_STRING_CODE};
    use SetCodeFault::{AuthoritySignature, AuthorizationFormat, Creation};

    /// The payload of the list item at the start of `buf`, which it advances past the item.
    fn list<'a>(buf: &mut &'a [u8]) -> Option<&'a [u8]> {
        let item = Item::decode(buf).ok().filter(|item| item.list)?;
        let payload = buf.get(..item.payload_length)?;
        *buf = &buf[item.payload_length..];
        Some(payload)
    }

    /// The number of items in `buf`, `None` if they are not well framed.
    fn count(mut buf: &[u8]) -> Option<usize> {
        let mut count = 0;
        while !buf.is_empty() {
            let item = Item::decode(&mut buf).ok()?;
            buf = buf.get(item.payload_length..)?;
            count += 1;
        }
        Some(count)
    }

    // The outer list's payload, which may be truncated or followed by more bytes.
    let rest = bytes.strip_prefix(&[4])?;
    let mut fields = match *rest.first()? {
        0xc0..=0xf7 => &rest[1..],
        long @ 0xf8.. => rest.get(1 + usize::from(long - 0xf7)..)?,
        _ => return None,
    };
    u64::decode(&mut fields).ok()?;
    u64::decode(&mut fields).ok()?;
    u128::decode(&mut fields).ok()?;
    u128::decode(&mut fields).ok()?;
    u64::decode(&mut fields).ok()?;
    if fields.first() == Some(&EMPTY_STRING_CODE) {
        return Some(Creation);
    }
    Address::decode(&mut fields).ok()?;
    U256::decode(&mut fields).ok()?;
    Bytes::decode(&mut fields).ok()?;
    AccessList::decode(&mut fields).ok()?;

    let Some(mut tuples) = list(&mut fields) else { return Some(AuthorizationFormat) };
    while !tuples.is_empty() {
        let Some(mut tuple) = list(&mut tuples) else { return Some(AuthorizationFormat) };
        if U256::decode(&mut tuple).is_err() ||
            Address::decode(&mut tuple).is_err() ||
            u64::decode(&mut tuple).is_err() ||
            count(tuple) != Some(3)
        {
            return Some(AuthorizationFormat);
        }
        if u8::decode(&mut tuple).is_err() ||
            U256::decode(&mut tuple).is_err() ||
            U256::decode(&mut tuple).is_err()
        {
            return Some(AuthoritySignature);
        }
    }
    // The transaction's own signature: three items, which fail for a reason of their own.
    if count(fields) == Some(3) {
        None
    } else {
        Some(AuthorizationFormat)
    }
}

/// A transaction that ran.
#[derive(Debug)]
pub struct Executed {
    /// The transaction with its sender.
    pub transaction: Recovered<TransactionSigned>,
    /// The receipt.
    pub receipt: Receipt,
    pre: State,
    bundle: BundleState,
}

impl Executed {
    /// The state after the transaction. The storage of the `wiped` accounts is cleared first, as
    /// a creation over them should (`KnownFailure::StorageDroppedOnCreation`).
    pub fn state(&self, wiped: &[Address]) -> State {
        let mut state = self.pre.clone();
        for address in wiped {
            if let Some(account) = state.get_mut(address) {
                account.storage.clear();
            }
        }
        // As Reth applies a bundle to its database.
        for (address, account) in &self.bundle.state {
            let Some(info) = &account.info else {
                state.remove(address);
                continue;
            };
            let entry = state.entry(*address).or_default();
            if account.status.was_destroyed() {
                entry.storage.clear();
            }
            entry.balance = info.balance;
            entry.nonce = info.nonce;
            if info.is_empty_code_hash() {
                entry.code = Bytes::new();
            } else if let Some(code) =
                info.code.as_ref().or_else(|| self.bundle.contracts.get(&info.code_hash))
            {
                entry.code = code.original_bytes();
            }
            for (key, slot) in &account.storage {
                if slot.present_value.is_zero() {
                    entry.storage.remove(key);
                } else {
                    entry.storage.insert(*key, slot.present_value);
                }
            }
        }
        state
    }
}

/// Runs `transaction` over `pre` in a block of `network` as `env` describes it, and checks the
/// block it would be in against the content rules of the consensus.
pub fn execute(
    network: Network,
    env: &BlockEnv,
    pre: &State,
    transaction: Recovered<TransactionSigned>,
) -> Result<Executed, Rejection> {
    let header = Header {
        number: env.number,
        beneficiary: env.coinbase,
        difficulty: env.difficulty,
        gas_limit: env.gas_limit,
        timestamp: env.timestamp,
        base_fee_per_gas: env.base_fee,
        ommers_hash: EMPTY_OMMER_ROOT_HASH,
        ..Default::default()
    };
    let body = BlockBody { transactions: vec![transaction.inner().clone()], ..Default::default() };
    let block = SealedBlock::seal_slow(Block { header, body });

    let rules = rules(network);
    let (config, consensus) = &*rules;
    let mut executor =
        config.executor_for_block(database(pre), &block).expect("EtcEvmConfig has no error");
    executor.apply_pre_execution_changes().map_err(Rejection::Execution)?;
    executor.execute_transaction(transaction.clone()).map_err(Rejection::Execution)?;
    let [receipt] = <[Receipt; 1]>::try_from(executor.receipts().to_vec())
        .expect("one transaction has one receipt");
    let bundle = executor.into_state();

    // The content rules: the fork's signature and replay protection rules. The gas used, the
    // receipts root and the bloom are the executor's own, not under test here.
    let header = Header { gas_used: receipt.cumulative_gas_used, ..block.header().clone() };
    let block = RecoveredBlock::new_unhashed(
        Block { header, body: block.body().clone() },
        vec![transaction.signer()],
    );
    let result = BlockExecutionResult {
        receipts: vec![receipt.clone()],
        gas_used: receipt.cumulative_gas_used,
        ..Default::default()
    };
    let root_and_bloom = Some((block.header().receipts_root, block.header().logs_bloom));
    consensus
        .validate_block_post_execution(&block, &result, root_and_bloom, None)
        .map_err(Rejection::Consensus)?;

    Ok(Executed { transaction, receipt, pre: pre.clone(), bundle })
}

/// The EVM config and the consensus of a network.
type Rules = Arc<(EtcEvmConfig, EtcConsensus<EtcChainSpec>)>;

/// The rules of `network`, with no seal check, built once.
fn rules(network: Network) -> Rules {
    static RULES: LazyLock<Mutex<HashMap<Network, Rules>>> = LazyLock::new(Default::default);
    let mut rules = RULES.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let rules = rules.entry(network).or_insert_with(|| {
        let chain_spec = network.chain_spec();
        let consensus = EtcConsensus::with_required(chain_spec.clone(), RequiredBlocks::none())
            .with_seal_policy(SealCheckPolicy::Off);
        Arc::new((EtcEvmConfig::new(chain_spec), consensus))
    });
    rules.clone()
}

/// The state `pre` as a database.
fn database(pre: &State) -> InMemoryDB {
    let mut db = InMemoryDB::default();
    for (address, account) in pre {
        let mut info =
            AccountInfo::default().with_balance(account.balance).with_nonce(account.nonce);
        if !account.code.is_empty() {
            info = info.with_code(Bytecode::new_raw(account.code.clone()));
        }
        db.insert_account_info(address, info);
        for (key, value) in &account.storage {
            db.insert_account_storage(address, key, value);
        }
    }
    db
}

/// The state root of `state`.
pub fn state_root(state: &State) -> B256 {
    state_root_unhashed(state.iter().map(|(address, account)| {
        let storage = account.storage.iter().map(|(key, value)| (B256::from(*key), *value));
        let account = TrieAccount {
            nonce: account.nonce,
            balance: account.balance,
            storage_root: storage_root_unhashed(storage),
            code_hash: keccak256(&account.code),
        };
        (*address, account)
    }))
}

/// The hash of the RLP list of `logs`.
pub fn logs_hash(logs: &[Log]) -> B256 {
    let mut encoded = Vec::new();
    alloy_rlp::encode_list(logs, &mut encoded);
    keccak256(encoded)
}

/// A receipt as the fixtures give it.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FixtureReceipt {
    /// Hash of the transaction.
    pub transaction_hash: B256,
    /// Transaction type; in `rlp`.
    #[serde(rename = "type")]
    pub kind: U256,
    /// Gas used by the block so far; in `rlp`.
    pub cumulative_gas_used: U256,
    /// Logs bloom; in `rlp`.
    pub bloom: Bloom,
    /// The logs; in `rlp`.
    pub logs: IgnoredAny,
    /// Success, from Atlantis.
    pub status: Option<bool>,
    /// The state root after the transaction, before Atlantis.
    pub post_state: Option<B256>,
    /// The encoded receipt.
    pub rlp: Bytes,
}

/// Checks `receipts`, of the transactions with `hashes`, against the fixture's. A receipt before
/// Atlantis (`eip658` false) holds the state root after its transaction, which Reth does not
/// compute: it is encoded with the fixture's, so every other field is checked.
pub fn check_receipts(
    expected: &[FixtureReceipt],
    receipts: &[Receipt],
    hashes: &[B256],
    eip658: bool,
) -> Result<(), String> {
    if expected.len() != receipts.len() {
        return Err(format!("{} receipts, the fixture has {}", receipts.len(), expected.len()));
    }
    for (index, ((expected, receipt), hash)) in
        expected.iter().zip(receipts).zip(hashes).enumerate()
    {
        let status = match (eip658, expected.status, expected.post_state) {
            (true, Some(_), None) => Eip658Value::Eip658(receipt.success),
            (false, None, Some(root)) => Eip658Value::PostState(root),
            _ => return Err(format!("receipt {index} is not one of its fork (EIP-658: {eip658})")),
        };
        let encoded = ReceiptEnvelope::from_typed(
            receipt.tx_type,
            ReceiptWithBloom::new(
                alloy_consensus::Receipt {
                    status,
                    cumulative_gas_used: receipt.cumulative_gas_used,
                    logs: receipt.logs.clone(),
                },
                receipt.bloom(),
            ),
        )
        .encoded_2718();
        if expected.transaction_hash != *hash || expected.rlp != encoded {
            return Err(format!(
                "receipt {index} differs: success {}, gas used {}, {} logs; the fixture's is {expected:?}",
                receipt.success,
                receipt.cumulative_gas_used,
                receipt.logs.len()
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(error: HandlerError) -> Rejection {
        Rejection::Execution(BlockExecutionError::Validation(BlockValidationError::other(error)))
    }

    #[test]
    fn a_rejection_is_explained_by_the_exceptions_of_its_cause() {
        let low = refused(HandlerError::InvalidNonce { expected: 2, got: 1 });
        assert!(low.is_explained_by("TransactionException.NONCE_MISMATCH_TOO_LOW"));
        assert!(!low.is_explained_by("TransactionException.NONCE_MISMATCH_TOO_HIGH"));
        // Clients that report it differently are alternatives.
        assert!(low.is_explained_by(
            "TransactionException.INTRINSIC_GAS_TOO_LOW|TransactionException.NONCE_MISMATCH_TOO_LOW"
        ));
        assert!(!low.is_explained_by("NONCE_MISMATCH_TOO_LOW"));

        let leading_zero = Rejection::Decode(Eip2718Error::RlpError(alloy_rlp::Error::LeadingZero));
        assert!(leading_zero.is_explained_by("TransactionException.RLP_LEADING_ZEROS_NONCE"));
        assert!(!leading_zero.is_explained_by("TransactionException.RLP_ERROR_EOF"));
        assert!(!leading_zero.is_explained_by("TransactionException.INVALID_SIGNATURE_VRS"));

        let high_s =
            Rejection::Consensus(EtcConsensusError::HighSSignature { hash: B256::ZERO }.into());
        assert!(high_s.is_explained_by("TransactionException.INVALID_SIGNATURE_VRS"));
        assert!(!high_s.is_explained_by("TransactionException.INVALID_CHAINID"));

        let uncle = Rejection::Consensus(
            EtcConsensusError::UncleHeader {
                hash: B256::ZERO,
                source: Box::new(EtcConsensusError::ZeroDifficulty.into()),
            }
            .into(),
        );
        assert!(uncle.is_explained_by("BlockException.INVALID_DIFFICULTY"));
        assert!(!uncle.is_explained_by("BlockException.INVALID_GASLIMIT"));
    }

    #[test]
    fn a_legacy_transaction_reports_its_own_decoding_error() {
        // A list with a nonce that has a leading zero.
        let Err(Rejection::Decode(err)) = decode_transaction(&[0xc3, 0x82, 0x00, 0x01]) else {
            panic!("decoded")
        };
        assert!(matches!(err, Eip2718Error::RlpError(alloy_rlp::Error::LeadingZero)), "{err:?}");
    }

    #[test]
    fn the_state_root_of_no_accounts_is_the_empty_root() {
        assert_eq!(state_root(&State::new()), alloy_consensus::EMPTY_ROOT_HASH);
    }
}

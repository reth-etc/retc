//! UPSTREAM SHIM (not an item of `docs/UPSTREAM_SHIMS.md`): the engine answers an invalid payload
//! with the `Display` string of the consensus error alone, so the driver recovers whether it was
//! transient by parsing the string back.
//!
//! Remove when: the engine handle reports why a payload was invalid in a typed form that carries
//! `Consensus::is_transient_error`'s answer (nothing proposes this yet). Then the two call sites
//! in `etc_sync::driver` read the flag from it instead of calling
//! [`is_transient_validation_error`].

use crate::EtcConsensusError;
use reth_consensus::ConsensusError;

/// Whether `message` is the validation error an engine answered `INVALID` with for a transient
/// consensus error (a timestamp in the future, or
/// [`EtcConsensusError::UncleAncestorsUnavailable`]). The check rebuilds the error from the message
/// and compares `Display`s; a changed `Display` makes it `false` (final for the caller) and the
/// pinning tests fail.
pub fn is_transient_validation_error(message: &str) -> bool {
    rebuild_transient(message).is_some_and(|rebuilt| rebuilt == message)
}

/// The `Display` of the transient error `message` parses as, if it parses as one.
fn rebuild_transient(message: &str) -> Option<String> {
    if let Some(rest) = message.strip_prefix("ancestor ") {
        let (missing, rest) = rest.split_once(" needed for the uncles of block ")?;
        let block = rest.strip_suffix(" is unavailable")?;
        let error = EtcConsensusError::UncleAncestorsUnavailable {
            block: block.parse().ok()?,
            missing: missing.parse().ok()?,
        };
        return Some(error.to_string());
    }
    if let Some(rest) = message.strip_prefix("invalid uncle header ") {
        let (hash, source) = rest.split_once(": ")?;
        let error = EtcConsensusError::UncleHeader {
            hash: hash.parse().ok()?,
            source: Box::new(future_timestamp(source)?),
        };
        return Some(error.to_string());
    }
    future_timestamp(message).map(|error| error.to_string())
}

/// The [`ConsensusError::TimestampIsInFuture`] `message` is the `Display` of, if it is.
fn future_timestamp(message: &str) -> Option<ConsensusError> {
    let rest = message.strip_prefix("block timestamp ")?;
    let (timestamp, present) = rest.split_once(" is in the future compared to our clock time ")?;
    Some(ConsensusError::TimestampIsInFuture {
        timestamp: timestamp.parse().ok()?,
        present_timestamp: present.parse().ok()?,
    })
}

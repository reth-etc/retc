//! The warning about a built-in checkpoint far below the head the peers claim; design in
//! `docs/architecture/cheap-chain.md`, "The per-release checkpoint", "What it does not close".

use super::Driver;
use crate::{
    link::{FORK_VERIFY_DEPTH, MAX_FORK_DEPTH},
    report::fmt_int,
};
use alloy_primitives::B256;
use etc_consensus::RequiredBlocks;
use reth_network_p2p::BlockClient;
use tracing::warn;

/// How far, in blocks, the best head a peer claims may be above the highest required block before
/// the driver warns that the release's checkpoint is old: the verify depth. A release cuts the
/// checkpoint 50,000 blocks behind the head, which keeps a fresh one inside it; past it a fork can
/// lie wholly above the checkpoint, where nothing pins the chain (`docs/architecture/
/// cheap-chain.md`, "A cheap chain as tall as the honest one").
pub(super) const STALE_CHECKPOINT_DISTANCE: u64 = FORK_VERIFY_DEPTH;

/// How much further the claimed head must climb above the checkpoint, from the distance the last
/// warning gave, for the driver to warn again: the maximum fork depth (about two and a half
/// months), beyond which the common-ancestor search no longer reaches a fork. It keeps a node that
/// runs for months from repeating the line.
pub(super) const STALE_CHECKPOINT_STEP: u64 = MAX_FORK_DEPTH;

/// The highest block the built-in checkpoint of the release protects, when it is in force: the
/// highest required block, and `None` when the chain has no checkpoint or the operator disabled it
/// (`--etc.no-checkpoint`, already logged at startup). In force means `required` holds the
/// checkpoint's own pair.
pub(super) fn protected_to(
    checkpoint: Option<(u64, B256)>,
    required: &RequiredBlocks,
) -> Option<u64> {
    let (number, hash) = checkpoint?;
    if required.at(number) != Some(hash) {
        return None;
    }
    required.as_slice().last().map(|block| block.number)
}

/// What the warning says, and the state that keeps it from repeating.
#[derive(Debug)]
pub(super) struct StaleCheckpoint {
    /// [`STALE_CHECKPOINT_DISTANCE`] in production; tests lower it to stay with short chains.
    distance: u64,
    /// [`STALE_CHECKPOINT_STEP`] in production; tests lower it.
    step: u64,
    /// How far above the highest required block the claimed head was when the driver last warned,
    /// `None` before the first warning.
    warned_at: Option<u64>,
}

/// The facts a warning carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StaleNotice {
    /// The highest block the checkpoint (or the operator's required blocks) protects.
    pub(super) protected_to: u64,
    /// The best head a peer claims.
    pub(super) claimed: u64,
}

impl StaleNotice {
    /// How many blocks the claimed head is above the protected one.
    pub(super) const fn distance(&self) -> u64 {
        self.claimed.saturating_sub(self.protected_to)
    }

    /// The sentence for the operator, in plain words.
    pub(super) fn message(&self) -> String {
        format!(
            "this release's built-in checkpoint is old: block {} is the highest block the node \
             requires peers' chains to hold, and a peer claims a head at block {}, {} blocks \
             above it. The initial sync (and a node that was offline for weeks) is protected \
             against a fake low-work chain only up to that block, and a chain forked above it \
             could pass. Use a newer release, whose checkpoint is recent, or pass a recent block \
             of your own with --required-block-hashes <number>=<hash> (take the hash from a node \
             or an explorer you trust)",
            fmt_int(self.protected_to),
            fmt_int(self.claimed),
            fmt_int(self.distance()),
        )
    }
}

impl Default for StaleCheckpoint {
    fn default() -> Self {
        Self {
            distance: STALE_CHECKPOINT_DISTANCE,
            step: STALE_CHECKPOINT_STEP,
            warned_at: None,
        }
    }
}

impl StaleCheckpoint {
    /// Lowers the distance and the step, for tests with short chains.
    #[cfg(test)]
    pub(super) const fn set_limits(&mut self, distance: u64, step: u64) {
        self.distance = distance;
        self.step = step;
    }

    /// Notes that the best head a peer claims is at `claimed` while the checkpoint protects up to
    /// `protected_to`. Returns the notice to log when the head is further above than
    /// [`STALE_CHECKPOINT_DISTANCE`] and no warning was given yet, or the last one was
    /// [`STALE_CHECKPOINT_STEP`] closer; `None` otherwise.
    pub(super) fn observe(&mut self, protected_to: u64, claimed: u64) -> Option<StaleNotice> {
        let notice = StaleNotice { protected_to, claimed };
        let distance = notice.distance();
        if distance <= self.distance {
            return None;
        }
        if self.warned_at.is_some_and(|last| distance < last.saturating_add(self.step)) {
            return None;
        }
        self.warned_at = Some(distance);
        Some(notice)
    }

    /// Test access to the distance of the last warning.
    #[cfg(test)]
    pub(super) const fn warned_at(&self) -> Option<u64> {
        self.warned_at
    }
}

impl<P, C: BlockClient> Driver<P, C> {
    /// Notes the number of a head a peer claims ([`Driver::on_resolved`]) and warns the operator,
    /// once and again only when it is a whole [`STALE_CHECKPOINT_STEP`] worse, that the checkpoint
    /// of the release is old. Returns the notice it logged. Only a log line: a peer that claims a
    /// head it does not have costs the operator a warning at most.
    pub(super) fn note_claimed_head(&mut self, claimed: u64) -> Option<StaleNotice> {
        let protected_to = protected_to(
            self.consensus.chain_spec().checkpoint(),
            self.consensus.required_blocks(),
        )?;
        let notice = self.stale.observe(protected_to, claimed)?;
        warn!(
            target: "etc::driver",
            protected_to = notice.protected_to,
            claimed = notice.claimed,
            distance = notice.distance(),
            "{}",
            notice.message()
        );
        Some(notice)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_eips::BlockNumHash;

    fn required(pairs: &[(u64, u8)]) -> RequiredBlocks {
        RequiredBlocks::new(
            pairs.iter().map(|&(number, byte)| BlockNumHash {
                number,
                hash: B256::repeat_byte(byte),
            }),
        )
        .unwrap()
    }

    #[test]
    fn the_distance_and_the_step_are_what_the_docs_say() {
        assert_eq!(STALE_CHECKPOINT_DISTANCE, 90_000);
        assert_eq!(STALE_CHECKPOINT_STEP, 500_000);
        // A fresh release's checkpoint (cut 50,000 blocks behind the head) is inside the distance.
        const { assert!(50_000 < STALE_CHECKPOINT_DISTANCE) };
    }

    #[test]
    fn nothing_is_said_up_to_the_distance_and_one_warning_comes_just_past_it() {
        let mut stale = StaleCheckpoint::default();
        assert_eq!(stale.observe(1_000_000, 1_000_000), None);
        assert_eq!(stale.observe(1_000_000, 1_000_000 + STALE_CHECKPOINT_DISTANCE), None);
        // A head below the checkpoint (a peer that lags) is no staleness.
        assert_eq!(stale.observe(1_000_000, 10), None);
        assert_eq!(stale.warned_at(), None);
        let notice = stale.observe(1_000_000, 1_000_000 + STALE_CHECKPOINT_DISTANCE + 1).unwrap();
        assert_eq!(notice.distance(), STALE_CHECKPOINT_DISTANCE + 1);
        assert_eq!(stale.warned_at(), Some(STALE_CHECKPOINT_DISTANCE + 1));
    }

    #[test]
    fn the_warning_is_not_repeated_until_the_claim_is_a_whole_step_worse() {
        let mut stale = StaleCheckpoint::default();
        let first = 1_000_000 + STALE_CHECKPOINT_DISTANCE + 10;
        assert!(stale.observe(1_000_000, first).is_some());
        // The same claim, a higher one, a lower one, and one just short of a step: silent.
        assert_eq!(stale.observe(1_000_000, first), None);
        assert_eq!(stale.observe(1_000_000, first + 1_000), None);
        assert_eq!(stale.observe(1_000_000, first - 5), None);
        assert_eq!(stale.observe(1_000_000, first + STALE_CHECKPOINT_STEP - 1), None);
        // A whole step worse: it warns again, and the step counts from there.
        let second = first + STALE_CHECKPOINT_STEP;
        let notice = stale.observe(1_000_000, second).unwrap();
        assert_eq!(notice.claimed, second);
        assert_eq!(stale.observe(1_000_000, second + STALE_CHECKPOINT_STEP - 1), None);
        assert!(stale.observe(1_000_000, second + STALE_CHECKPOINT_STEP).is_some());
    }

    #[test]
    fn the_message_says_the_checkpoint_is_old_and_what_protects_the_sync() {
        let notice = StaleNotice { protected_to: 25_668_000, claimed: 26_000_000 };
        let message = notice.message();
        assert!(message.contains("built-in checkpoint is old"), "{message}");
        assert!(message.contains("newer release"), "{message}");
        assert!(message.contains("--required-block-hashes"), "{message}");
        assert!(message.contains("25,668,000"), "{message}");
        assert!(message.contains("26,000,000"), "{message}");
        assert!(message.contains("332,000 blocks"), "{message}");
        assert!(!message.contains('\n'));
    }

    #[test]
    fn the_checkpoint_protects_only_when_it_is_in_force() {
        let checkpoint = Some((100, B256::repeat_byte(7)));
        // In force: the highest required block, the checkpoint's own or an operator's higher one.
        assert_eq!(protected_to(checkpoint, &required(&[(50, 1), (100, 7)])), Some(100));
        assert_eq!(protected_to(checkpoint, &required(&[(100, 7), (400, 9)])), Some(400));
        // Disabled by the operator (only the pins remain), or another hash at its number.
        assert_eq!(protected_to(checkpoint, &required(&[(50, 1)])), None);
        assert_eq!(protected_to(checkpoint, &RequiredBlocks::none()), None);
        assert_eq!(protected_to(checkpoint, &required(&[(100, 8)])), None);
        // No checkpoint: a custom genesis, or a release cut without one.
        assert_eq!(protected_to(None, &required(&[(50, 1)])), None);
    }
}

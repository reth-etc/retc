//! The comparison of a verified chunk's tip with the other claimants, before the chunk is handed
//! over: one bounded round of directed requests for their header at the tip's number and, when
//! one shows another header there, a second resolution of that peer's claim; the heavier verified
//! chunk is handed over ([`super::catch_up::resolve_sync`]).
//!
//! Answers are compared by hash only and no seal is checked on them; the second resolution is the
//! ordinary one, held to every rule of the first. It needs one honest peer among the rivals asked;
//! a fully eclipsed node is not helped.
//!
//! Design: `docs/architecture/cheap-chain.md`, "Comparing the claimants at the chunk tip", and
//! `docs/architecture/sync.md`, "Comparing the claimants".

use super::catch_up::{Descent, ResolveOutcome, Resolved, SyncRequest, Weighing};
use super::chain::{ChainProbe, ProbeFault, FUTURE_HEAD_MARGIN};
use super::is_better_head;
use crate::link::unix_now;
use alloy_consensus::{constants::MAXIMUM_EXTRA_DATA_SIZE, Header};
use alloy_eips::merge::ALLOWED_FUTURE_BLOCK_TIME_SECONDS;
use alloy_primitives::{B256, U256};
use std::{sync::Arc, time::Duration};
use tokio::time::{timeout_at, Instant};
use tracing::debug;

/// Most other claimants a chunk's tip is compared with: the trusted peers first, then the others
/// in an order a peer cannot predict ([`super::Driver::rivals`]).
pub(super) const MAX_RIVALS: usize = 8;

/// The longest the comparison round takes, all requests together (they are concurrent): an honest
/// peer answers in well under a second, and one that does not answer in time is ignored.
pub(super) const COMPARE_TIMEOUT: Duration = Duration::from_secs(10);

/// What the resolution of a dissenting claim gets on top of twice the time the first resolution
/// took ([`budget`]): the head fetch, the probe and the search of an honest peer take a second or
/// two, and its walk and seals no longer than the first's.
pub(super) const DISSENT_GRACE: Duration = Duration::from_secs(30);

/// How long the resolution of a dissenting claim may take, when the first resolution took `first`:
/// twice that plus [`DISSENT_GRACE`]. A dissent costs the dissenter nothing, so without a bound a
/// liar that dissents could add a full walk (up to about 50 minutes) to every chunk.
pub(super) const fn budget(first: Duration) -> Duration {
    first.saturating_mul(2).saturating_add(DISSENT_GRACE)
}

/// Whether a rival's answer at the tip's number breaks a header rule that needs neither a seal nor
/// a parent (zero difficulty, extra data over 32 bytes, more gas used than the limit): no honest
/// peer sends one, so it is reported and its dissent ignored.
fn breaks_seal_free_rules(header: &Header) -> bool {
    header.difficulty.is_zero()
        || header.extra_data.len() > MAXIMUM_EXTRA_DATA_SIZE
        || header.gas_used > header.gas_limit
}

/// Whether `outcome`, of a dissenting claim's resolution, is a failure that
/// [`super::Driver::on_head_resolved`] penalises: not a followable target and not a resolution
/// that decided nothing (a backfill started, the local head unreadable).
pub(super) const fn failed(outcome: &ResolveOutcome) -> bool {
    match outcome {
        ResolveOutcome::Target { weighing, .. } => matches!(
            weighing,
            Weighing::Walked(
                Descent::Refused(_) | Descent::ForkTooDeep | Descent::Deferred(_),
                _
            )
        ),
        ResolveOutcome::Busy | ResolveOutcome::LocalHead(_) => false,
        _ => true,
    }
}

/// Another claimant a chunk's tip is compared with: its claim, and whether it may be walked below
/// the verify depth (`PeerState::deny_deep_walk`).
#[derive(Debug, Clone)]
pub(super) struct Rival {
    /// The rival's claimed head, as a resolution of its own would start from.
    pub(super) request: SyncRequest,
    /// Whether its chain may be walked below the verify depth.
    pub(super) deep_walk: bool,
}

/// The tip of the verified chunk `resolved` produced, if any: its hash, its number and the total
/// difficulty its walk verified.
pub(super) const fn chunk_tip(resolved: &Resolved) -> Option<(B256, u64, U256)> {
    match &resolved.outcome {
        ResolveOutcome::Target { hash, number, weighing: Weighing::Chunk { proof, .. } } => {
            Some((*hash, *number, proof.td))
        }
        _ => None,
    }
}

/// Asks each of `rivals` for its header numbered `number`, all at once and for at most
/// [`COMPARE_TIMEOUT`], and returns the first rival (in `rivals`' order) whose header there is not
/// `tip`. A rival that does not answer in time, has no header there, or shows one dated beyond the
/// clock drift (`FUTURE_HEAD_MARGIN`) is ignored; one whose answer no honest peer gives is
/// reported and ignored.
pub(super) async fn dissenter(
    probe: &Arc<dyn ChainProbe>,
    rivals: &[Rival],
    tip: B256,
    number: u64,
) -> Option<Rival> {
    let deadline = Instant::now() + COMPARE_TIMEOUT;
    let asked = rivals
        .iter()
        .map(|rival| timeout_at(deadline, probe.header_numbered(rival.request.peer, number)));
    let answers = futures::future::join_all(asked).await;
    let mut dissent = None;
    let latest = unix_now().saturating_add(ALLOWED_FUTURE_BLOCK_TIME_SECONDS + FUTURE_HEAD_MARGIN);
    for (rival, answer) in rivals.iter().zip(answers) {
        let peer = rival.request.peer;
        match answer {
            Ok(Ok(header)) if header.number == number && breaks_seal_free_rules(&header) => {
                debug!(target: "etc::driver", %peer, number, "another claimant shows a header that breaks the header rules at the chunk's tip");
                probe.report_bad(peer);
            }
            Ok(Ok(header)) if header.number == number && header.timestamp > latest => {}
            Ok(Ok(header)) if header.number == number => {
                let hash = header.hash_slow();
                if hash != tip && dissent.is_none() {
                    debug!(target: "etc::driver", %peer, number, %tip, %hash, "another claimant shows another header at the chunk's tip");
                    dissent = Some(rival.clone());
                }
            }
            Ok(Ok(_) | Err(ProbeFault::Malformed(_))) => probe.report_bad(peer),
            Ok(Err(_)) | Err(_) => {}
        }
    }
    dissent
}

/// The resolution whose verified chunk is heavier ([`is_better_head`] of the tips): `first`, the
/// claimant's, unless `second`, the dissenter's, beats it. The loser's request is the winner's
/// [`Resolved::outweighed`] when it produced a chunk too; a dissenter whose resolution failed
/// ([`failed`]) is `first`'s [`Resolved::dissent_failed`], so it pays as for a resolution of its
/// own.
pub(super) fn heavier(first: Resolved, second: Resolved) -> Resolved {
    let (Some((_, first_number, first_td)), Some((_, second_number, second_td))) =
        (chunk_tip(&first), chunk_tip(&second))
    else {
        debug!(target: "etc::driver", peer = %second.request.peer, "the dissenting claimant's chain produced no chunk; keeping the first");
        let dissent_failed = failed(&second.outcome).then_some((second.request, second.outcome));
        return Resolved { dissent_failed, ..first };
    };
    if is_better_head((second_td, second_number), (first_td, first_number)) {
        debug!(target: "etc::driver", peer = %second.request.peer, %second_td, %first_td, "the dissenting claimant's chunk is heavier; handing it over instead");
        Resolved { outweighed: Some(first.request), ..second }
    } else {
        debug!(target: "etc::driver", peer = %second.request.peer, %second_td, %first_td, "the dissenting claimant's chunk is not heavier; keeping the first");
        Resolved { outweighed: Some(second.request), ..first }
    }
}

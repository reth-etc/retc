//! The fetch client of the engine's downloads, which excuses a peer for an empty bodies answer.
//!
//! The pipeline's bodies downloader asks every peer for the bodies of the claimed chain. An honest
//! peer on another chain, or behind, answers empty, and Reth would penalise it with a bad message
//! until it bans it: the node would lose its honest source. Every other report goes through, so a
//! peer serving wrong headers or bodies is still banned rather than asked again for ever. Past
//! [`MAX_EMPTY`] empty answers per [`EMPTY_WINDOW`] a peer's answers are held back: the downloader
//! re-asks at once, and with no other idle peer it would ask the same one in a hot loop.

use alloy_primitives::B256;
use reth_network_api::PeerId;
use reth_network_p2p::{
    download::DownloadClient, error::PeerRequestResult, headers::client::HeadersRequest,
    priority::Priority, BalRequirement, BlockAccessListsClient, BlockClient, BodiesClient,
    HeadersClient,
};
use std::{
    collections::HashMap,
    fmt,
    future::Future,
    ops::RangeInclusive,
    pin::Pin,
    sync::{Arc, Mutex, PoisonError},
    task::{ready, Context, Poll},
    time::{Duration, Instant},
};
use tokio::time::Sleep;

/// Peers held at most; past it the set starts over, which only lets an empty answer be reported.
const MAX_EXCUSED: usize = 1024;

/// Empty answers per peer delivered at once within [`EMPTY_WINDOW`]; the later ones are held.
const MAX_EMPTY: u32 = 32;

/// How long a peer's count of empty answers runs before it starts over.
const EMPTY_WINDOW: Duration = Duration::from_secs(60);

/// How long an empty answer past [`MAX_EMPTY`] is held back before it is delivered.
const EMPTY_BACKOFF: Duration = Duration::from_secs(1);

/// A peer's run of empty bodies answers: how many since `since`, and how many are still to be
/// excused, at most [`MAX_EMPTY`] (held answers overlap; a single-body fetch never reports one).
#[derive(Debug)]
struct Run {
    since: Instant,
    empty: u32,
    pending: u32,
}

/// Peers whose bodies answers were empty, shared by the clones of one client.
type Excused = Arc<Mutex<HashMap<PeerId, Run>>>;

/// `C` that drops one [`DownloadClient::report_bad_message`] per empty bodies answer of a peer
/// until it answers non-empty, and forwards every other request and report.
#[derive(Debug, Clone)]
pub struct ExcuseEmpty<C> {
    inner: C,
    excused: Excused,
}

impl<C> ExcuseEmpty<C> {
    /// Wraps `inner`, with no peer excused.
    pub fn new(inner: C) -> Self {
        Self { inner, excused: Excused::default() }
    }
}

impl<C: DownloadClient> DownloadClient for ExcuseEmpty<C> {
    fn report_bad_message(&self, peer_id: PeerId) {
        let mut excused = self.excused.lock().unwrap_or_else(PoisonError::into_inner);
        let run = excused.get_mut(&peer_id);
        let excuse = run.is_some_and(|run| {
            let pending = run.pending > 0;
            run.pending = run.pending.saturating_sub(1);
            pending
        });
        drop(excused);
        if !excuse {
            self.inner.report_bad_message(peer_id);
        }
    }

    fn num_connected_peers(&self) -> usize {
        self.inner.num_connected_peers()
    }
}

impl<C: HeadersClient> HeadersClient for ExcuseEmpty<C> {
    type Header = C::Header;
    type Output = C::Output;

    fn get_headers_with_priority(
        &self,
        request: HeadersRequest,
        priority: Priority,
    ) -> Self::Output {
        self.inner.get_headers_with_priority(request, priority)
    }
}

impl<C: BodiesClient> BodiesClient for ExcuseEmpty<C> {
    type Body = C::Body;
    type Output = Noted<C::Output>;

    fn get_block_bodies_with_priority_and_range_hint(
        &self,
        hashes: Vec<B256>,
        priority: Priority,
        range_hint: Option<RangeInclusive<u64>>,
    ) -> Self::Output {
        Noted {
            answer: self
                .inner
                .get_block_bodies_with_priority_and_range_hint(hashes, priority, range_hint),
            excused: self.excused.clone(),
            held: None,
        }
    }
}

impl<C: BlockAccessListsClient> BlockAccessListsClient for ExcuseEmpty<C> {
    type Output = C::Output;

    fn get_block_access_lists_with_priority_and_requirement(
        &self,
        hashes: Vec<B256>,
        priority: Priority,
        requirement: BalRequirement,
    ) -> Self::Output {
        self.inner.get_block_access_lists_with_priority_and_requirement(
            hashes,
            priority,
            requirement,
        )
    }
}

impl<C: BlockClient> BlockClient for ExcuseEmpty<C> {
    type Block = C::Block;
}

/// A bodies answer that, once it arrives, excuses its peer if it is empty and stops excusing it
/// otherwise ([`ExcuseEmpty`]). Past `MAX_EMPTY` it is held back `EMPTY_BACKOFF` first, still
/// excused: reporting would ban an honest peer that lacks a fork the node syncs from another one.
pub struct Noted<F: Future> {
    answer: F,
    excused: Excused,
    held: Option<(Pin<Box<Sleep>>, F::Output)>,
}

impl<F: Future> fmt::Debug for Noted<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Noted").finish_non_exhaustive()
    }
}

impl<F, B> Future for Noted<F>
where
    F: Future<Output = PeerRequestResult<Vec<B>>> + Unpin,
    F::Output: Unpin,
{
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        if this.held.is_none() {
            let answer = ready!(Pin::new(&mut this.answer).poll(cx));
            let mut backoff = false;
            if let Ok(bodies) = &answer {
                let mut excused = this.excused.lock().unwrap_or_else(PoisonError::into_inner);
                if bodies.data().is_empty() {
                    if excused.len() >= MAX_EXCUSED {
                        excused.clear();
                    }
                    let new = || Run { since: Instant::now(), empty: 0, pending: 0 };
                    let run = excused.entry(bodies.peer_id()).or_insert_with(new);
                    if run.since.elapsed() >= EMPTY_WINDOW {
                        *run = new();
                    }
                    run.empty = run.empty.saturating_add(1);
                    run.pending = (run.pending + 1).min(MAX_EMPTY);
                    backoff = run.empty > MAX_EMPTY;
                } else {
                    excused.remove(&bodies.peer_id());
                }
            }
            if !backoff {
                return Poll::Ready(answer);
            }
            this.held = Some((Box::pin(tokio::time::sleep(EMPTY_BACKOFF)), answer));
        }
        let (sleep, _) = this.held.as_mut().expect("set above");
        ready!(sleep.as_mut().poll(cx));
        let (_, answer) = this.held.take().expect("set above");
        Poll::Ready(answer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reth_ethereum_primitives::BlockBody;
    use reth_network_peers::WithPeerId;
    use std::{
        future::{ready, Ready},
        sync::atomic::{AtomicUsize, Ordering},
    };

    /// A client whose one peer answers every bodies request with `bodies` and that counts the
    /// reports that reach it.
    #[derive(Debug, Default)]
    struct Counting {
        peer: PeerId,
        bodies: Vec<BlockBody>,
        reports: AtomicUsize,
    }

    impl DownloadClient for Counting {
        fn report_bad_message(&self, _peer_id: PeerId) {
            self.reports.fetch_add(1, Ordering::SeqCst);
        }

        fn num_connected_peers(&self) -> usize {
            1
        }
    }

    impl BodiesClient for Counting {
        type Body = BlockBody;
        type Output = Ready<PeerRequestResult<Vec<BlockBody>>>;

        fn get_block_bodies_with_priority_and_range_hint(
            &self,
            _: Vec<B256>,
            _: Priority,
            _: Option<RangeInclusive<u64>>,
        ) -> Self::Output {
            ready(Ok(WithPeerId::new(self.peer, self.bodies.clone())))
        }
    }

    fn client(bodies: Vec<BlockBody>) -> ExcuseEmpty<Counting> {
        ExcuseEmpty::new(Counting { peer: PeerId::random(), bodies, reports: AtomicUsize::new(0) })
    }

    #[tokio::test]
    async fn an_empty_bodies_answer_is_excused_once() {
        let client = client(Vec::new());
        let peer = client.get_block_bodies(vec![B256::ZERO]).await.unwrap().peer_id();

        client.report_bad_message(peer);
        assert_eq!(client.inner.reports.load(Ordering::SeqCst), 0);

        client.report_bad_message(peer);
        assert_eq!(client.inner.reports.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_peer_answering_empty_over_and_over_is_slowed_past_the_limit_not_reported() {
        let client = client(Vec::new());
        let start = tokio::time::Instant::now();
        for _ in 0..MAX_EMPTY + 3 {
            let peer = client.get_block_bodies(vec![B256::ZERO]).await.unwrap().peer_id();
            client.report_bad_message(peer);
        }
        assert_eq!(client.inner.reports.load(Ordering::SeqCst), 0);
        assert_eq!(start.elapsed(), EMPTY_BACKOFF * 3);
    }

    #[tokio::test(start_paused = true)]
    async fn held_answers_reported_after_later_ones_are_all_excused() {
        let client = client(Vec::new());
        for _ in 0..MAX_EMPTY {
            let peer = client.get_block_bodies(vec![B256::ZERO]).await.unwrap().peer_id();
            client.report_bad_message(peer);
        }
        let (first, second) = tokio::join!(
            client.get_block_bodies(vec![B256::ZERO]),
            client.get_block_bodies(vec![B256::ZERO])
        );
        client.report_bad_message(first.unwrap().peer_id());
        client.report_bad_message(second.unwrap().peer_id());
        assert_eq!(client.inner.reports.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_report_after_a_non_empty_answer_or_none_goes_through() {
        let client = client(vec![BlockBody::default()]);
        let peer = client.get_block_bodies(vec![B256::ZERO]).await.unwrap().peer_id();

        client.report_bad_message(peer);
        client.report_bad_message(PeerId::random());

        assert_eq!(client.inner.reports.load(Ordering::SeqCst), 2);
    }
}

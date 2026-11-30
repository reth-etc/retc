//! The comparison of a chunk's tip with the other claimants ([`super::super::rivals`]) over a
//! network where each peer serves its own chain: a liar's cheap chunk is overtaken by one honest
//! peer's header at its tip, a round with no dissent costs at most its bound, and a lighter
//! dissenter does not keep the chunk from being handed over.

use super::*;
use crate::driver::rivals::{COMPARE_TIMEOUT, DISSENT_GRACE};
use std::{
    collections::{HashMap, HashSet},
    sync::atomic::{AtomicUsize, Ordering},
};

/// A header client over several chains (each from the genesis block), serving one at a time: a
/// request by hash switches to the chain that holds the hash, and requests by number are answered
/// from the chain served last, as the claimant's own chain would be on the network. Records the
/// hashes asked for. The chains marked slow ([`Self::slow`]) answer each request by number only
/// after [`SLOW_ANSWER`].
#[derive(Clone, Debug)]
struct ChainsClient {
    chains: Arc<Vec<TestFullBlockClient>>,
    members: Arc<Vec<B256Set>>,
    current: Arc<AtomicUsize>,
    by_hash: Arc<Mutex<Vec<B256>>>,
    slow: Arc<Mutex<HashSet<usize>>>,
}

/// How long a slow chain of [`ChainsClient`] takes to answer a request by number: just inside
/// `WALK_STALL`, and longer than a dissent's grace ([`DISSENT_GRACE`]).
const SLOW_ANSWER: Duration = Duration::from_secs(WALK_STALL.as_secs() - 10);

impl ChainsClient {
    fn new(chains: &[Vec<SealedHeader>]) -> Self {
        let clients = chains
            .iter()
            .map(|chain| {
                let client = TestFullBlockClient::default();
                for header in chain {
                    client.insert(header.clone(), BlockBody::default());
                }
                client
            })
            .collect();
        let members = chains.iter().map(|chain| chain.iter().map(SealedHeader::hash).collect());
        Self {
            chains: Arc::new(clients),
            members: Arc::new(members.collect()),
            current: Arc::default(),
            by_hash: Arc::default(),
            slow: Arc::default(),
        }
    }

    /// Makes the chain at `index` (in the order given to [`Self::new`]) slow.
    fn make_slow(&self, index: usize) {
        self.slow.lock().unwrap().insert(index);
    }

    /// Whether the header `hash` was asked for by hash.
    fn asked_for(&self, hash: B256) -> bool {
        self.by_hash.lock().unwrap().contains(&hash)
    }

    fn served(&self) -> &TestFullBlockClient {
        &self.chains[self.current.load(Ordering::SeqCst)]
    }
}

impl DownloadClient for ChainsClient {
    fn report_bad_message(&self, _peer_id: PeerId) {}

    fn num_connected_peers(&self) -> usize {
        self.served().num_connected_peers()
    }
}

impl HeadersClient for ChainsClient {
    type Header = Header;
    type Output = HeadersFut;

    fn get_headers_with_priority(
        &self,
        request: HeadersRequest,
        priority: Priority,
    ) -> Self::Output {
        if let BlockHashOrNumber::Hash(hash) = request.start {
            self.by_hash.lock().unwrap().push(hash);
            if let Some(index) = self.members.iter().position(|chain| chain.contains(&hash)) {
                self.current.store(index, Ordering::SeqCst);
            }
        }
        let slow = matches!(request.start, BlockHashOrNumber::Number(_))
            && self.slow.lock().unwrap().contains(&self.current.load(Ordering::SeqCst));
        let response = self.served().get_headers_with_priority(request, priority);
        if !slow {
            return Box::pin(response);
        }
        Box::pin(async move {
            tokio::time::sleep(SLOW_ANSWER).await;
            response.await
        })
    }
}

impl BodiesClient for ChainsClient {
    type Body = BlockBody;
    type Output = <TestFullBlockClient as BodiesClient>::Output;

    fn get_block_bodies_with_priority_and_range_hint(
        &self,
        hashes: Vec<B256>,
        priority: Priority,
        range_hint: Option<RangeInclusive<u64>>,
    ) -> Self::Output {
        self.served().get_block_bodies_with_priority_and_range_hint(hashes, priority, range_hint)
    }
}

impl BlockClient for ChainsClient {
    type Block = Block;
}

/// A probe over each peer's own chain: what the network's probe does, a request aimed at the peer.
/// A silent peer never answers a request by number. Records the requests by number.
#[derive(Debug, Default)]
struct ChainsProbe {
    chains: Mutex<HashMap<PeerId, Vec<SealedHeader>>>,
    silent: Mutex<HashSet<PeerId>>,
    numbered: Mutex<Vec<(PeerId, u64)>>,
}

impl ChainsProbe {
    fn serve(&self, peer: PeerId, chain: &[SealedHeader]) {
        self.chains.lock().unwrap().insert(peer, chain.to_vec());
    }

    fn header(&self, peer: PeerId, number: u64) -> Result<Header, chain::ProbeFault> {
        self.chains
            .lock()
            .unwrap()
            .get(&peer)
            .and_then(|chain| chain.iter().find(|header| header.number == number))
            .map(|header| header.clone_header())
            .ok_or(chain::ProbeFault::Unavailable)
    }
}

impl chain::ChainProbe for ChainsProbe {
    fn header_at(
        &self,
        peer: PeerId,
        _head: &SealedHeader,
        number: u64,
    ) -> futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>> {
        let answer = self.header(peer, number);
        Box::pin(async move { answer })
    }

    fn header_numbered(
        &self,
        peer: PeerId,
        number: u64,
    ) -> futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>> {
        self.numbered.lock().unwrap().push((peer, number));
        if self.silent.lock().unwrap().contains(&peer) {
            return Box::pin(futures::future::pending());
        }
        let answer = self.header(peer, number);
        Box::pin(async move { answer })
    }

    fn report_bad(&self, _peer: PeerId) {}

    fn disconnect(&self, _peer: PeerId) {}
}

/// The node of the comparison: three canonical blocks, a cheap chain of minimum difficulty (slow
/// blocks) and an honest one of growing difficulty, both forking at the local head; a chunk is ten
/// blocks, so the tip of the first chunk is block 12 on both chains.
struct Rig {
    driver: Driver<TestFactory, ChainsClient>,
    recorded: Arc<Mutex<Recorded>>,
    client: ChainsClient,
    probe: Arc<ChainsProbe>,
    canonical: Vec<SealedHeader>,
    cheap: Vec<SealedHeader>,
    honest: Vec<SealedHeader>,
}

fn rig() -> Rig {
    let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
    let cheap = valid_chain(Some(&canonical[2]), 30, 120, 7);
    let honest = valid_chain(Some(&canonical[2]), 30, FAST_BLOCK_TIME, 1);
    assert!(total_difficulty(&honest[..10]) > total_difficulty(&cheap[..10]));
    let with = |fork: &[SealedHeader]| canonical.iter().chain(fork).cloned().collect::<Vec<_>>();
    let client = ChainsClient::new(&[with(&cheap), with(&honest)]);
    let (mut driver, recorded, _outcomes) = driver_over(
        &canonical,
        u64::MAX,
        client.clone(),
        B256Set::default(),
        B256Set::default(),
    );
    driver.sync.set_backfill_threshold(3);
    driver.sync.set_chunk(10);
    let probe = Arc::new(ChainsProbe::default());
    driver.probe = probe.clone();
    // The engine backfills to whichever tip is named (SYNCING), so the chunk waits in the link.
    recorded.lock().unwrap().syncing.extend([cheap[9].hash(), honest[9].hash()]);
    Rig { driver, recorded, client, probe, canonical, cheap, honest }
}

impl Rig {
    /// Connects `peer`, which serves `chain` (its fork above the local head) and claims `td` for
    /// the block of it numbered `head`, without starting a resolution: the peers are all there
    /// when the first one starts.
    async fn connect(&mut self, peer: PeerId, chain: &[SealedHeader], head: u64, td: U256) {
        let served: Vec<_> = self.canonical.iter().chain(chain).cloned().collect();
        self.probe.serve(peer, &served);
        let header = served.iter().find(|header| header.number == head).expect("a head").clone();
        let resolving = self.driver.sync.resolving_mut().replace(B256::ZERO);
        self.driver.on_peer_event(session(peer, &header, Some(td))).await;
        *self.driver.sync.resolving_mut() = resolving;
    }

    /// The total difficulty of `chain` (a fork above the local head) up to its block `number`.
    fn td_at(&self, chain: &[SealedHeader], number: u64) -> U256 {
        let above = chain.iter().take_while(|header| header.number <= number).cloned();
        total_difficulty(&self.canonical) + total_difficulty(&above.collect::<Vec<_>>())
    }

    /// Resolves the best claim, and what it starts, to the end.
    async fn sync(&mut self) {
        self.driver.catch_up().await;
        self.driver.settle().await;
    }

    /// The hashes of the headers of the chunk in the link, the last `len` of them.
    fn slot_tail(&self, len: usize) -> Vec<B256> {
        let (_, headers) = slot(&self.driver).expect("a chunk was handed over");
        headers[headers.len() - len..].to_vec()
    }
}

#[tokio::test]
async fn a_lone_liars_cheap_chunk_is_overtaken_because_one_honest_peer_disagrees() {
    // The liar claims the most work for its cheap chain and is resolved first. The honest peer,
    // asked for its header at the chunk's tip (block 12), shows another one: its claim is
    // resolved, its chunk is heavier at the same height, and it is what is handed over.
    let mut rig = rig();
    let (liar, honest) = (PeerId::random(), PeerId::random());
    let (cheap, honest_chain) = (rig.cheap.clone(), rig.honest.clone());
    rig.connect(liar, &cheap, 32, U256::MAX >> 8).await;
    let honest_td = rig.td_at(&honest_chain, 32);
    rig.connect(honest, &honest_chain, 32, honest_td).await;

    rig.sync().await;

    assert!(rig.client.asked_for(cheap.last().unwrap().hash()), "the liar was not resolved");
    assert_eq!(rig.probe.numbered.lock().unwrap().as_slice(), [(honest, 12)]);
    assert_eq!(heads(&rig.recorded), [honest_chain[9].hash()]);
    assert_eq!(rig.slot_tail(10), hashes(&honest_chain[..10]));
    let target = rig.driver.sync.sync_target().clone().expect("a target");
    let honest_tip = (honest, honest_chain[9].hash(), rig.td_at(&honest_chain, 12));
    assert_eq!((target.peer, target.head, target.work), honest_tip);
    // The claim that lost rests, and so does its peer; the honest one does not.
    assert!(rig.driver.peer_state.is_peer_cooling(&liar));
    assert!(rig.driver.sync.unavailable().contains_key(&cheap.last().unwrap().hash()));
    assert!(!rig.driver.peer_state.is_peer_cooling(&honest));
}

#[tokio::test]
async fn without_the_honest_peer_the_liars_cheap_chunk_is_handed_over() {
    // The control of the test above: no other claimant, no comparison, the cheap chunk goes.
    let mut rig = rig();
    let liar = PeerId::random();
    let cheap = rig.cheap.clone();
    rig.connect(liar, &cheap, 32, U256::MAX >> 8).await;

    rig.sync().await;

    assert!(rig.probe.numbered.lock().unwrap().is_empty());
    assert_eq!(heads(&rig.recorded), [cheap[9].hash()]);
    assert_eq!(rig.slot_tail(10), hashes(&cheap[..10]));
}

#[tokio::test]
async fn a_round_with_no_dissent_costs_no_second_walk_and_at_most_its_bound() {
    // The claimant and a peer on the same chain that claims another head of it: the peer agrees
    // at the tip, so nothing else is resolved and the chunk is handed over at once. A peer that
    // never answers delays the hand-over by the round's bound at most, and is ignored.
    tokio::time::pause();
    for silent in [false, true] {
        let mut rig = rig();
        let honest_chain = rig.honest.clone();
        let (claimant, agreeing, mute) = (PeerId::random(), PeerId::random(), PeerId::random());
        rig.connect(claimant, &honest_chain, 32, rig.td_at(&honest_chain, 32)).await;
        rig.connect(agreeing, &honest_chain, 30, rig.td_at(&honest_chain, 30)).await;
        if silent {
            rig.probe.silent.lock().unwrap().insert(mute);
            rig.connect(mute, &honest_chain, 31, rig.td_at(&honest_chain, 31)).await;
        }
        let start = Instant::now();

        rig.sync().await;

        let elapsed = start.elapsed();
        assert_eq!(heads(&rig.recorded), [honest_chain[9].hash()]);
        assert_eq!(rig.slot_tail(10), hashes(&honest_chain[..10]));
        let target = rig.driver.sync.sync_target().clone().expect("a target");
        assert_eq!(target.peer, claimant);
        // The agreeing peer's head was never fetched: no second resolution.
        for head in [&honest_chain[27], &honest_chain[28]] {
            assert!(!rig.client.asked_for(head.hash()), "another claim was resolved");
        }
        let mut asked = rig.probe.numbered.lock().unwrap().clone();
        asked.sort();
        let mut expected = vec![(agreeing, 12)];
        if silent {
            expected.push((mute, 12));
            expected.sort();
            assert!(elapsed >= COMPARE_TIMEOUT, "the round did not wait for the silent peer");
            assert!(elapsed < COMPARE_TIMEOUT + Duration::from_secs(1), "{elapsed:?}");
        } else {
            assert!(elapsed < COMPARE_TIMEOUT, "the round waited with all answers in: {elapsed:?}");
        }
        assert_eq!(asked, expected);
        assert!(!rig.driver.peer_state.is_peer_cooling(&claimant));
        assert!(!rig.driver.peer_state.is_peer_cooling(&agreeing));
    }
}

#[tokio::test]
async fn a_dissenter_whose_chain_is_lighter_does_not_block_the_hand_over() {
    // The honest claimant is resolved first; the liar shows another header at the tip, so its
    // claim is resolved too, and its chunk is lighter: the honest chunk is handed over, and the
    // liar's claim rests.
    let mut rig = rig();
    let (honest, liar) = (PeerId::random(), PeerId::random());
    let (cheap, honest_chain) = (rig.cheap.clone(), rig.honest.clone());
    let honest_td = rig.td_at(&honest_chain, 32);
    rig.connect(honest, &honest_chain, 32, honest_td).await;
    rig.connect(liar, &cheap, 32, honest_td - U256::from(1)).await;

    rig.sync().await;

    assert!(rig.client.asked_for(cheap.last().unwrap().hash()), "the dissenter was not resolved");
    assert_eq!(rig.probe.numbered.lock().unwrap().as_slice(), [(liar, 12)]);
    assert_eq!(heads(&rig.recorded), [honest_chain[9].hash()]);
    assert_eq!(rig.slot_tail(10), hashes(&honest_chain[..10]));
    let target = rig.driver.sync.sync_target().clone().expect("a target");
    assert_eq!(target.peer, honest);
    assert!(rig.driver.peer_state.is_peer_cooling(&liar));
    assert!(!rig.driver.peer_state.is_peer_cooling(&honest));
}

#[tokio::test]
async fn a_dissenter_whose_walk_is_slow_pays_for_it_and_is_not_compared_with_the_claim_again() {
    // The honest claimant is resolved first; the liar shows another header at the tip, claims
    // nearly as much, and then serves its walk slowly. Its resolution is cut off at its budget
    // (twice the first's, plus the grace), not after a whole walk: the honest chunk is handed
    // over and the liar rests, not compared again with the honest claim's next chunks.
    tokio::time::pause();
    let mut rig = rig();
    let (honest, liar) = (PeerId::random(), PeerId::random());
    let (cheap, honest_chain) = (rig.cheap.clone(), rig.honest.clone());
    rig.client.make_slow(0);
    let honest_td = rig.td_at(&honest_chain, 32);
    rig.connect(honest, &honest_chain, 32, honest_td).await;
    rig.connect(liar, &cheap, 32, honest_td - U256::from(1)).await;
    let start = Instant::now();

    rig.sync().await;

    let elapsed = start.elapsed();
    assert!(rig.client.asked_for(cheap.last().unwrap().hash()), "the dissenter was not resolved");
    assert_eq!(rig.probe.numbered.lock().unwrap().as_slice(), [(liar, 12)]);
    assert!(elapsed >= DISSENT_GRACE, "the dissenter's walk was not waited for: {elapsed:?}");
    assert!(elapsed < SLOW_ANSWER, "the dissenter's walk held the hand-over: {elapsed:?}");
    assert_eq!(heads(&rig.recorded), [honest_chain[9].hash()]);
    assert_eq!(rig.slot_tail(10), hashes(&honest_chain[..10]));
    let target = rig.driver.sync.sync_target().clone().expect("a target");
    assert_eq!(target.peer, honest);
    assert!(rig.driver.peer_state.is_peer_cooling(&liar), "the dissenter does not rest");
    assert!(rig.driver.sync.unavailable().contains_key(&cheap.last().unwrap().hash()));
    assert!(!rig.driver.peer_state.is_peer_cooling(&honest));

    // Rested, it would be a rival of any other claim, but not of the one it failed against.
    tokio::time::advance(PEER_COOLDOWN.max(UNAVAILABLE_COOLDOWN) + Duration::from_secs(1)).await;
    assert!(!rig.driver.peer_state.is_peer_cooling(&liar));
    let claim =
        SyncRequest { peer: honest, hash: honest_chain.last().unwrap().hash(), td: honest_td };
    assert!(rig.driver.rivals(&claim).iter().all(|rival| rival.request.peer != liar));
    let other = SyncRequest { hash: B256::repeat_byte(7), ..claim };
    assert!(rig.driver.rivals(&other).iter().any(|rival| rival.request.peer == liar));
}

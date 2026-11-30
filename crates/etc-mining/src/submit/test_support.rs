use super::*;
use etc_consensus::{test_utils::test_consensus, RequiredBlocks};
use etc_sync::link;

/// A solution a [`Submitter::for_tests`] submitter queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueuedSolution {
    /// Number of the sealed block.
    pub number: u64,
    /// Its nonce.
    pub nonce: B64,
    /// Its mix hash.
    pub mix_hash: B256,
}

/// The queue behind [`Submitter::for_tests`], in the order the blocks were queued.
#[derive(Debug, Clone, Default)]
pub struct QueuedSolutions(Arc<std::sync::Mutex<Vec<QueuedSolution>>>);

impl QueuedSolutions {
    fn push(&self, solution: QueuedSolution) {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(solution);
    }

    /// The solutions queued so far.
    pub fn all(&self) -> Vec<QueuedSolution> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }
}

impl Submitter {
    /// A submitter over a fresh test consensus and an idle link, with no head to fall behind, and
    /// the handle to the solutions it queues. For the tests of the crates that submit.
    pub fn for_tests(registry: WorkRegistry, noverify: bool) -> (Self, QueuedSolutions) {
        let (driver, _backfill) = link::pair(RequiredBlocks::none());
        let (_head, head_rx) = watch::channel(0);
        let queued = QueuedSolutions::default();
        let sink = {
            let queued = queued.clone();
            Box::new(move |block: SealedBlock<Block>| {
                let header = block.header();
                queued.push(QueuedSolution {
                    number: header.number,
                    nonce: header.nonce,
                    mix_hash: header.mix_hash,
                });
                true
            })
        };
        let submitter =
            Self::with_sink(registry, test_consensus(), driver, sink, head_rx, noverify);
        (submitter, queued)
    }
}

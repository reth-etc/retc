use super::*;

/// Tests: holds the first fork run that reaches it, before its fork mark, until released; armed
/// with [`Self::arm_any`], the first run of any kind, before it writes. Fires once: a node built
/// again (a restart) with the same hold passes.
#[derive(Debug, Clone, Default)]
pub struct ForkHold(Arc<ForkHoldInner>);

#[derive(Debug, Default)]
struct ForkHoldInner {
    armed: AtomicBool,
    any: AtomicBool,
    held: AtomicBool,
    release: tokio::sync::Notify,
}

impl ForkHold {
    /// Holds the next fork run that reaches the hold.
    pub fn arm(&self) {
        self.0.armed.store(true, Ordering::SeqCst);
    }

    /// Holds the next run that reaches the hold, an extension of the head as well as a fork.
    pub fn arm_any(&self) {
        self.0.any.store(true, Ordering::SeqCst);
        self.arm();
    }

    /// Whether a run waits at the hold.
    pub fn is_held(&self) -> bool {
        self.0.held.load(Ordering::SeqCst)
    }

    /// Lets the held run (or the next one to arrive) go on.
    pub fn release(&self) {
        self.0.release.notify_one();
    }

    pub(super) async fn pass(&self, fork: bool) {
        let wanted = fork || self.0.any.load(Ordering::SeqCst);
        if wanted && self.0.armed.swap(false, Ordering::SeqCst) {
            self.0.held.store(true, Ordering::SeqCst);
            self.0.release.notified().await;
        }
    }
}

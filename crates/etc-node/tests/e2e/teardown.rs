//! The end of a test's nodes.

use etc_node::EtcNode;
use reth_e2e_test_utils::NodeHelperType;
use reth_tasks::Runtime;
use std::time::Duration;

/// How long a node may take to shut down.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(60);

/// Stops the nodes it holds when dropped, as SIGTERM does: the engine handles what it was sent,
/// saves its canonical blocks and stops. Without it the test's runtime drops the tasks with work in
/// flight, and the engine's thread logs into the next test.
#[derive(Default)]
pub(crate) struct Teardown(Vec<Runtime>);

impl Teardown {
    /// A teardown of `nodes`.
    pub(crate) fn of<'a>(nodes: impl IntoIterator<Item = &'a NodeHelperType<EtcNode>>) -> Self {
        let mut teardown = Self::default();
        for node in nodes {
            teardown.add(node);
        }
        teardown
    }

    /// Adds `node`, e.g. one launched again on its data directory.
    pub(crate) fn add(&mut self, node: &NodeHelperType<EtcNode>) {
        self.0.push(node.inner.task_executor.clone());
    }
}

impl Drop for Teardown {
    fn drop(&mut self) {
        let runtimes = std::mem::take(&mut self.0);
        // The shutdown blocks this thread until the engine is done; other workers drive its tasks.
        tokio::task::block_in_place(|| {
            for runtime in runtimes {
                if !runtime.graceful_shutdown_with_timeout(SHUTDOWN_TIMEOUT) {
                    eprintln!("a node did not shut down within {SHUTDOWN_TIMEOUT:?}");
                }
            }
        });
    }
}

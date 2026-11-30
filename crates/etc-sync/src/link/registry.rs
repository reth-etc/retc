use super::*;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

/// Links by node, for a process that launches several nodes (the end-to-end harness): the driver
/// and the backfill of one node find each other through its static files directory. Either end
/// creates the link on first use. Only the driver end is handed out publicly;
/// `EtcBackfill::for_registry` takes the backfill end. Tests only.
#[derive(Debug, Clone)]
pub struct LinkRegistry {
    required: RequiredBlocks,
    links: Arc<std::sync::Mutex<HashMap<PathBuf, Arc<Inner>>>>,
}

impl Default for LinkRegistry {
    /// A registry whose links require nothing.
    fn default() -> Self {
        Self::new(RequiredBlocks::none())
    }
}

impl LinkRegistry {
    /// A registry whose links are made over `required`.
    pub fn new(required: RequiredBlocks) -> Self {
        Self { required, links: Arc::default() }
    }

    fn inner(&self, static_files: &Path) -> Arc<Inner> {
        let mut links = self.links.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        links
            .entry(static_files.to_path_buf())
            .or_insert_with(|| Inner::new(self.required.clone()))
            .clone()
    }

    /// The driver's end of the link of the node whose static files directory is `static_files`.
    pub fn driver_end(&self, static_files: &Path) -> DriverEnd {
        DriverEnd { inner: self.inner(static_files) }
    }

    /// The backfill's end of the same link. Not public: only `EtcBackfill` holds it.
    pub(crate) fn backfill_end(&self, static_files: &Path) -> BackfillEnd {
        BackfillEnd { inner: self.inner(static_files) }
    }
}

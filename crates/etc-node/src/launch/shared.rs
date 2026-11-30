use super::LOCAL_QUEUE;
use etc_sync::local::{self, LocalBlocks, LocalInput};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{LazyLock, Mutex, PoisonError},
};

/// The local-block pairs of nodes that share one process, by static files directory. `compose`
/// runs once per part there, so the pair cannot travel in its result as the link's registry does.
pub(super) static SHARED_LOCALS: LazyLock<SharedLocals> = LazyLock::new(SharedLocals::default);

#[derive(Debug, Default)]
pub(super) struct SharedLocals(Mutex<HashMap<PathBuf, (LocalBlocks, Option<LocalInput>)>>);

impl SharedLocals {
    /// The producer's end, taken by the add-ons before the driver starts. A node launched again
    /// on its directory gets a new pair: the old input went to the old driver.
    pub(super) fn producer(&self, key: &Path) -> LocalBlocks {
        let mut pairs = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((blocks, Some(_))) = pairs.get(key) {
            return blocks.clone();
        }
        let (blocks, input) = local::pair(LOCAL_QUEUE);
        pairs.insert(key.to_path_buf(), (blocks.clone(), Some(input)));
        blocks
    }

    /// The driver's end of the pair [`Self::producer`] made.
    pub(super) fn input(&self, key: &Path) -> LocalInput {
        let mut pairs = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(input) = pairs.get_mut(key).and_then(|(_, input)| input.take()) {
            return input;
        }
        let (blocks, input) = local::pair(LOCAL_QUEUE);
        pairs.insert(key.to_path_buf(), (blocks, None));
        input
    }
}

//! Runs the Ethereum Classic execution specs (ECES) fixtures against Retc with the runner of
//! Reth's `ef-tests`. The fixtures are fetched by `scripts/fetch-eces-tests.sh` into
//! `eces-fixtures`; the crate is empty without the `eces-tests` feature.

#![cfg(feature = "eces-tests")]

pub mod blockchain;
pub mod difficulty;
pub mod exec;
pub mod known;
pub mod network;
pub mod shim;
pub mod state;
pub mod transaction;

pub use network::{Fork, Network};

use ef_tests::{Case, Error, Suite};
use known::KnownFailure;
use serde::de::DeserializeOwned;
use std::{
    any::Any,
    collections::BTreeSet,
    fs,
    marker::PhantomData,
    panic::{catch_unwind, AssertUnwindSafe},
    path::{Path, PathBuf},
};

/// A fixture format: what a file holds and how its entries run.
pub trait Format: std::fmt::Debug + Send + Sync + 'static {
    /// The contents of a file.
    type File: DeserializeOwned;

    /// Runs every entry of `file`, from the directory of `network` (lowercase): its name, and the
    /// known failures it confirmed or why it failed. A test with no entry is an entry that fails.
    fn run(file: &Self::File, network: &str) -> Vec<(String, Outcome)>;
}

/// The outcome of an entry: the known failures it confirmed, or why it failed.
pub type Outcome = Result<Vec<KnownFailure>, String>;

/// Fails unless `name`, a fork or network of a fixture, is the one of its directory, `network`.
pub fn in_directory(name: &str, network: &str) -> Result<(), String> {
    if name.to_lowercase() == network {
        Ok(())
    } else {
        Err(format!("{name} is not the network of the directory for_{network}"))
    }
}

/// A fixture file of the format `F`. It is read when it runs: the files of a directory are
/// gigabytes, which a suite loading all its cases first would hold.
#[derive(Debug)]
pub struct FixtureFile<F> {
    path: PathBuf,
    format: PhantomData<fn() -> F>,
}

impl<F: Format> Case for FixtureFile<F> {
    fn load(path: &Path) -> Result<Self, Error> {
        Ok(Self { path: path.into(), format: PhantomData })
    }

    /// Runs every entry, and fails with the failures of all of them.
    fn run(self) -> Result<(), Error> {
        let path = &self.path;
        let text =
            fs::read_to_string(path).map_err(|error| Error::Io { path: path.clone(), error })?;
        let file = serde_json::from_str(&text)
            .map_err(|error| Error::CouldNotDeserialize { path: path.clone(), error })?;
        let network = path
            .components()
            .find_map(|part| part.as_os_str().to_str()?.strip_prefix("for_"))
            .ok_or_else(|| {
                Error::Assertion("the file is not under a for_<network> directory".into())
            })?;
        let results = F::run(&file, network);
        let total = results.len();
        let mut failures = Vec::new();
        let mut confirmed = Vec::new();
        for (name, result) in results {
            match result {
                Ok(known) => confirmed.extend(known),
                Err(err) => failures.push(format!("{name}: {err}")),
            }
        }
        known::record(path, confirmed);
        match failures.len() {
            0 if total > 0 => Ok(()),
            0 => Err(Error::Assertion("the file has no entries".to_string())),
            failed => Err(Error::Assertion(format!(
                "{failed} of {total} entries failed:\n{}",
                failures.join("\n")
            ))),
        }
    }
}

/// The fixtures of the format `F` under a directory, as a Reth `Suite`.
#[derive(Debug)]
pub struct Fixtures<F> {
    path: PathBuf,
    format: PhantomData<fn() -> F>,
}

impl<F: Format> Suite for Fixtures<F> {
    type Case = FixtureFile<F>;

    fn suite_path(&self) -> &Path {
        &self.path
    }
}

impl<F: Format> Fixtures<F> {
    /// The fixtures under `path`.
    pub const fn new(path: PathBuf) -> Self {
        Self { path, format: PhantomData }
    }

    /// Runs the directory `for_<name>` of each of `names`, which must be all the directories
    /// there are and hold fixtures, prints the known failures each confirmed, and fails with
    /// the directories that failed.
    pub fn run_all(&self, names: impl IntoIterator<Item = String>) {
        let expected: BTreeSet<String> =
            names.into_iter().map(|name| format!("for_{}", name.to_lowercase())).collect();
        let found: BTreeSet<String> = fs::read_dir(&self.path)
            .unwrap_or_else(|err| {
                panic!("{}: {err}; run scripts/fetch-eces-tests.sh", self.path.display())
            })
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            found,
            expected,
            "the directories of {} are not the networks'",
            self.path.display()
        );
        let mut failed = Vec::new();
        for name in &expected {
            let directory = self.path.join(name);
            assert!(has_json(&directory), "{} holds no fixtures", directory.display());
            if catch_unwind(AssertUnwindSafe(|| self.run_only(name))).is_err() {
                failed.push(name.clone());
            }
            known::report(name, &directory);
        }
        assert!(failed.is_empty(), "failed directories: {failed:?}");
    }
}

fn has_json(directory: &Path) -> bool {
    fs::read_dir(directory).into_iter().flatten().flatten().any(|entry| {
        let path = entry.path();
        if path.is_dir() {
            has_json(&path)
        } else {
            path.extension().is_some_and(|ext| ext == "json")
        }
    })
}

/// The message of a caught panic.
pub(crate) fn panic_message(panic: &(dyn Any + Send)) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|message| (*message).to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "no message".to_string())
}

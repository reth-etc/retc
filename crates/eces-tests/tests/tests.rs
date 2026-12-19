//! The ECES fixtures, one test per format that runs every fork directory. Fetch them first with
//! `scripts/fetch-eces-tests.sh`; a missing or unexpected directory fails the test.

#![allow(missing_docs)]
#![cfg(feature = "eces-tests")]

use eces_tests::{
    blockchain::BlockchainTests, difficulty::DifficultyTests, state::StateTests,
    transaction::TransactionTests, Fixtures, Fork, Format, Network,
};
use std::{collections::BTreeSet, fs, path::PathBuf};

/// The formats, each a directory of the fixtures.
const FORMATS: [&str; 4] =
    ["blockchain_tests", "difficulty_tests", "state_tests", "transaction_tests"];

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("eces-fixtures")
}

fn run<F: Format>(format: &str, names: impl IntoIterator<Item = String>) {
    reth_tracing::init_test_tracing();
    Fixtures::<F>::new(fixtures().join(format)).run_all(names);
}

#[test]
fn the_fixtures_are_the_pinned_release_in_the_known_formats() {
    let read = |path: PathBuf| {
        fs::read_to_string(&path).unwrap_or_else(|err| {
            panic!("{}: {err}; run scripts/fetch-eces-tests.sh", path.display())
        })
    };
    let pinned = read(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../eces-rev"));
    let fetched = read(fixtures().join(".eces-rev"));
    assert_eq!(
        fetched.trim(),
        pinned.trim(),
        "the fixtures are not eces-rev's release; fetch them"
    );
    let directories: BTreeSet<String> = fs::read_dir(fixtures())
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.path().is_dir())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(directories, FORMATS.map(str::to_string).into(), "unknown fixture formats");
}

fn forks() -> impl Iterator<Item = String> {
    Fork::ALL.into_iter().map(|fork| fork.to_string())
}

/// The forks mainnet schedules: Wasp, which it does not, has no difficulty tests.
fn mainnet_forks() -> impl Iterator<Item = String> {
    Fork::ALL.into_iter().filter(|fork| *fork < Fork::Wasp).map(|fork| fork.to_string())
}

#[test]
fn blockchain_tests() {
    run::<BlockchainTests>("blockchain_tests", Network::all().map(|network| network.to_string()));
}

#[test]
fn state_tests() {
    // The state tests of the transition into Wasp are those at its Spiral side.
    let transition = Network::Transition { from: Fork::Spiral, to: Fork::Wasp };
    run::<StateTests>("state_tests", forks().chain([transition.to_string()]));
}

#[test]
fn transaction_tests() {
    run::<TransactionTests>("transaction_tests", forks());
}

#[test]
fn difficulty_tests() {
    run::<DifficultyTests>("difficulty_tests", mainnet_forks());
}

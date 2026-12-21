# Agents

## Formatting

Format with `cargo fmt-nightly --all` before committing. rustfmt.toml uses options only nightly rustfmt applies, so stable `cargo fmt` gives a different result. Elsewhere, `cargo +nightly fmt --all` is the equivalent. CI checks it (`fmt` in .github/workflows/lint.yml).

## Other checks

The jobs of lint.yml that run locally, from the repository root (CI runs the nightly ones on the nightly pinned in NIGHTLY):

- clippy: `cargo +nightly clippy --workspace --lib --examples --tests --benches --all-features --locked -- -D warnings`, and the same without `--all-features`.
- docs: `RUSTDOCFLAGS="--cfg docsrs --show-type-layout --generate-link-to-definition --enable-index-page -Zunstable-options -D warnings" cargo +nightly doc --workspace --all-features --no-deps --document-private-items --locked`.
- udeps: `cargo +nightly udeps --workspace --lib --examples --tests --benches --all-features --locked`.
- typos: `typos`.
- check-toml: `dprint check` (`dprint fmt` fixes).
- deny: `cargo deny --all-features check all`.
- msrv: `cargo +1.100 build --bin retc --workspace --locked` with `RUSTFLAGS="-D warnings"`.
- crate-checks: `cargo hack check --workspace`.
- feature-propagation: `zepter run check` (`zepter` fixes).
- no-test-deps: `cargo tree --package retc -e=features,no-dev | grep -E "arbitrary|proptest"` and `cargo tree -e features --edges normal -p retc | grep test-utils` print nothing.
- lint-actions: `actionlint`.

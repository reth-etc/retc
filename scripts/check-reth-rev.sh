#!/usr/bin/env bash
#
# Check that the whole workspace builds against the one Reth release `reth-rev` names: the single
# reference for "which Reth is this tree developed against". Reth is a set of git dependencies
# (it is not published on crates.io), so a bump touches many lines of Cargo.toml and a stale one
# would pull a second copy of Reth into the build. Run it before a change that moves the release,
# and in CI (ci.yml). It reads files only and needs no network.
#
# Usage: scripts/check-reth-rev.sh
#
# `reth-rev` holds `<tag> <commit sha>`, for example `v2.12.1 749867fe...`. Exits non-zero, with
# the reason, when
#   * reth-rev is not a tag and a full 40-hex commit SHA,
#   * a `reth-*`, `ef-tests` or `jsonrpsee` (Reth's vendored copy) entry of Cargo.toml is not a git
#     dependency on paradigmxyz/reth at that tag (a `path` dependency, another tag or a branch), or
#     there is none,
#   * a workspace member's Cargo.toml names one of them by anything but `workspace = true`, or
#   * Cargo.lock resolves Reth to anything but that tag at that commit.
#
# To move to another release: put its tag and commit in reth-rev, change the tag in Cargo.toml,
# take the evm2, alloy and reth-core (`reth-primitives-traits`) versions and any `[patch]` block of
# the release's own workspace manifest, run `cargo update` as needed, and fix the code.

set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

fail() {
  echo "check-reth-rev: $*" >&2
  exit 1
}

[[ -f reth-rev ]] || fail "$root/reth-rev is missing"
read -r tag sha extra < reth-rev || true
[[ -z "${extra:-}" && "${tag:-}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ && "${sha:-}" =~ ^[0-9a-f]{40}$ ]] ||
  fail "reth-rev must hold '<tag> <40-hex commit sha>', for example 'v2.12.1 <sha>'"

repo="https://github.com/paradigmxyz/reth"

# Every `reth-*` entry of [workspace.dependencies] that is not a crates.io one (`version = ...`,
# from reth-core), `ef-tests` (Reth's fixture runner) and `jsonrpsee` must read
# `git = "<repo>", tag = "<tag>"`.
entries="$(awk '/^\[/ { in_deps = ($0 == "[workspace.dependencies]") } in_deps' Cargo.toml |
  grep -E '^(reth-[a-z0-9-]+|ef-tests|jsonrpsee) *= *\{' | grep -v 'version *=' || true)"
[[ -n "$entries" ]] || fail "Cargo.toml has no Reth dependency"
bad="$(grep -v -F "git = \"$repo\", tag = \"$tag\"" <<< "$entries" || true)"
if [[ -n "$bad" ]]; then
  echo "$bad" >&2
  fail "these Cargo.toml entries are not git dependencies on $repo at tag $tag"
fi

# The members take Reth from the workspace table, never with a version, path, git or tag of
# their own.
members="$(grep -E '^(reth-[a-z0-9-]+|ef-tests|jsonrpsee) *=' crates/*/Cargo.toml bin/*/Cargo.toml |
  grep -v 'workspace *= *true' || true)"
if [[ -n "$members" ]]; then
  echo "$members" >&2
  fail "these member dependencies on Reth do not use 'workspace = true'"
fi

# Cargo.lock: every package from the Reth repository is at the tag and the commit.
sources="$(grep -E '^source = "git\+https://github\.com/paradigmxyz/reth\?' Cargo.lock |
  sort -u || true)"
[[ -n "$sources" ]] || fail "Cargo.lock resolves no package from $repo"
expected="source = \"git+$repo?tag=$tag#$sha\""
if [[ "$sources" != "$expected" ]]; then
  echo "$sources" >&2
  fail "Cargo.lock does not resolve Reth only to $tag at $sha (run cargo update or fix reth-rev)"
fi

echo "check-reth-rev: every Reth dependency is $tag ($sha)"

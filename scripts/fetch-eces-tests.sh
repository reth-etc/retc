#!/usr/bin/env bash
#
# Download the Ethereum Classic execution specs (ECES) fixtures that `eces-rev` pins into
# crates/eces-tests/eces-fixtures, the directory the `eces-tests` crate reads (it is gitignored).
# Reth's Makefile does the same for its EF and EEST fixtures; Retc has no Makefile.
#
# Usage: scripts/fetch-eces-tests.sh
#
# `eces-rev` holds `<release tag> <sha256 of fixtures.tar.gz>`, for example
# `tests-wasp@v0.1.0 <sha>`: the release of
# https://github.com/classix-dev/ethereum-classic-execution-specs whose asset
# `fixtures.tar.gz` is fetched. The download is refused unless its SHA-256 is the pinned one, and
# nothing is extracted before that. A directory that already holds that release is left alone.
# To move to another release, change the pin in `eces-rev` and run the script again.
#
# Requires bash, curl, tar and sha256sum or shasum.

set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

fail() {
  echo "fetch-eces-tests: $*" >&2
  exit 1
}

[[ -f eces-rev ]] || fail "$root/eces-rev is missing"
[[ "$(wc -l < eces-rev)" -eq 1 ]] || fail "eces-rev must be one line"
read -r tag sha extra < eces-rev || true
[[ -z "${extra:-}" && "${tag:-}" =~ ^tests(-[a-z0-9]+)*@v[0-9]+\.[0-9]+\.[0-9]+$ && "${sha:-}" =~ ^[0-9a-f]{64}$ ]] ||
  fail "eces-rev must hold '<tests[-name]@vX.Y.Z> <64-hex sha256>'"

dest="crates/eces-tests/eces-fixtures"
stamp="$dest/.eces-rev"
if [[ -f "$stamp" && "$(cat "$stamp")" == "$tag $sha" ]]; then
  echo "fetch-eces-tests: $dest already holds $tag"
  exit 0
fi

# `@` of the tag is %40 in the URL.
url="https://github.com/classix-dev/ethereum-classic-execution-specs/releases/download/${tag/@/%40}/fixtures.tar.gz"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
echo "fetch-eces-tests: downloading $tag"
curl --fail --silent --show-error --location --retry 3 --output "$work/fixtures.tar.gz" "$url"

if command -v sha256sum > /dev/null; then
  got="$(sha256sum "$work/fixtures.tar.gz" | cut -d ' ' -f 1)"
else
  got="$(shasum -a 256 "$work/fixtures.tar.gz" | cut -d ' ' -f 1)"
fi
[[ "$got" == "$sha" ]] || fail "sha256 of the download is $got, eces-rev pins $sha"

# The tarball holds one directory, `fixtures/`. Extracted beside `$dest` and moved into place
# complete, so an interrupted run leaves no partial fixtures.
staging="$dest.partial"
rm -rf "$staging"
mkdir -p "$staging"
tar -xzf "$work/fixtures.tar.gz" --strip-components=1 -C "$staging"
printf '%s %s\n' "$tag" "$sha" > "$staging/.eces-rev"
rm -rf "$dest"
mv "$staging" "$dest"
echo "fetch-eces-tests: $tag extracted into $dest"

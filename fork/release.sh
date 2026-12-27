#!/usr/bin/env bash
# Builds openab for Apple silicon Macs from dogfood and publishes it as a
# prerelease of this fork. See "Releases" in fork/README.md.
set -euo pipefail

target=aarch64-apple-darwin

die() {
  echo "release.sh: $*" >&2
  exit 1
}

dry_run=false
if [ "${1:-}" = --dry-run ]; then
  dry_run=true
  shift
fi
[ $# -eq 1 ] || die "usage: fork/release.sh [--dry-run] <version>-<n>"
release=$1
tag="solocrew@$release"

# Refuse anything but a fresh build of what origin/dogfood points to.
[[ $release =~ ^(.+)-[1-9][0-9]*$ ]] ||
  die "expected <version>-<n> with <n> a positive integer, got $release"
version=${BASH_REMATCH[1]}
cd "$(dirname "$0")/.."
# Assignments, so a failing git stops the script instead of reading as "no changes".
status=$(git status --porcelain --untracked-files=normal)
[ -z "$status" ] || die "the working tree has changes"
# The .gitignore's config.toml rule also hides .cargo/config.toml, which can
# change what cargo builds.
local_cargo=$(git ls-files --others -- .cargo)
[ -z "$local_cargo" ] || die "local files in .cargo/ would change the build: $local_cargo"
git fetch --quiet origin +refs/heads/dogfood:refs/remotes/origin/dogfood
head=$(git rev-parse HEAD)
[ "$head" = "$(git rev-parse refs/remotes/origin/dogfood)" ] || die "HEAD is not origin/dogfood"
# The same line upstream's release workflow rewrites.
cargo_version=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml)
[ "$version" = "$cargo_version" ] ||
  die "<version> must be the version in Cargo.toml ($cargo_version), got $version"
! git show-ref --verify --quiet "refs/tags/$tag" || die "tag $tag already exists here"
# A plain assignment, so a failed lookup stops the script instead of reading as "no tag".
remote_tag=$(git ls-remote --tags origin "refs/tags/$tag")
[ -z "$remote_tag" ] || die "tag $tag already exists on origin"

# Default features, as upstream builds its release binaries. --target-dir keeps
# the binary where the steps below read it, whatever a cargo config says. Panic
# and tracing locations of crates.io dependencies embed absolute paths under
# CARGO_HOME that strip can't remove, so map that prefix away
# (CARGO_ENCODED_RUSTFLAGS also overrides any local RUSTFLAGS).
CARGO_ENCODED_RUSTFLAGS="--remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=/cargo" \
  cargo build --release --locked --target "$target" --target-dir target
# The build read the checkout: refuse if it moved or changed meanwhile.
status=$(git status --porcelain --untracked-files=normal)
local_cargo=$(git ls-files --others -- .cargo)
[ "$(git rev-parse HEAD)" = "$head" ] && [ -z "$status$local_cargo" ] ||
  die "the checkout changed during the build"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
archive="openab-$release-macos-arm64.tar.gz"
# rustc strips debug info with the toolchain's rust-objcopy and only warns when
# that can't run (a toolchain used without rustup's proxies can't load its
# libLLVM). The debug map left behind names this Mac's build folders.
/usr/bin/strip -S -o "$tmp/openab" "target/$target/release/openab"
# macOS's own tar, for these options. Just the two files at the root: no
# AppleDouble entries, no extended attributes, and root ownership without this
# Mac's user names.
/usr/bin/tar --no-mac-metadata --no-xattrs --uid 0 --gid 0 --numeric-owner \
  -czf "$tmp/$archive" -C "$tmp" openab -C "$PWD" LICENSE
mkdir "$tmp/check"
/usr/bin/tar -xzf "$tmp/$archive" -C "$tmp/check"
"$tmp/check/openab" --version
# Prints "<sha256>  <archive>": the SoloCrew app pins both.
(cd "$tmp" && shasum -a 256 "$archive" | tee SHA256SUMS)

if $dry_run; then
  echo "dry run: nothing published"
  exit 0
fi
# Pushing the tag first fails if it appeared on another commit during the
# build, so the release can only point at the commit that was built.
git push --quiet origin "$head:refs/tags/$tag"
gh release create "$tag" -R hanamizuki/solocrew-openab --verify-tag --prerelease --title "$tag" \
  --notes "macOS arm64 build of dogfood at $(git rev-parse --short "$head")" \
  "$tmp/$archive" "$tmp/SHA256SUMS"

#!/usr/bin/env bash
# Builds openab for Apple silicon Macs from dogfood and publishes it as a
# prerelease of this fork. See "Releases" in fork/README.md.
#
#   fork/release.sh [--dry-run] <version>-<n>
#
# --dry-run builds, packages and checks the archive, then stops before
# publishing anything.
set -euo pipefail

repo=hanamizuki/solocrew-openab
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
version=${release%-*}
n=${release##*-}
tag="solocrew@$release"

# Refuse anything but a fresh build of what origin/dogfood points to.
[[ $release == *-* && $n =~ ^[1-9][0-9]*$ ]] ||
  die "expected <version>-<n> with <n> a positive integer, got $release"
cd "$(dirname "$0")/.."
[ -z "$(git status --porcelain)" ] || die "the working tree has changes"
git fetch --quiet origin
head=$(git rev-parse HEAD)
[ "$head" = "$(git rev-parse origin/dogfood)" ] || die "HEAD is not origin/dogfood"
# The same line upstream's release workflow rewrites.
cargo_version=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml)
[ "$version" = "$cargo_version" ] ||
  die "<version> must be the version in Cargo.toml ($cargo_version), got $version"
if git show-ref --verify --quiet "refs/tags/$tag"; then
  die "tag $tag already exists here"
fi
# A plain assignment, so a failed lookup stops the script instead of reading as "no tag".
remote_tag=$(git ls-remote --tags origin "refs/tags/$tag")
[ -z "$remote_tag" ] || die "tag $tag already exists on origin"

# Default features, as upstream builds its release binaries.
cargo build --release --locked --target "$target"
bin_dir="${CARGO_TARGET_DIR:-target}/$target/release"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
archive="openab-$release-macos-arm64.tar.gz"
# rustc strips debug info with the toolchain's rust-objcopy and only warns when
# that can't run (a toolchain used without rustup's proxies can't load its
# libLLVM). The debug map left behind names this Mac's build folders.
strip -S -o "$tmp/openab" "$bin_dir/openab"
# Just the two files at the root: no AppleDouble entries, no extended
# attributes, and root ownership without this Mac's user names.
tar --no-mac-metadata --no-xattrs --uid 0 --gid 0 --numeric-owner \
  -czf "$tmp/$archive" -C "$tmp" openab -C "$PWD" LICENSE
mkdir "$tmp/check"
tar -xzf "$tmp/$archive" -C "$tmp/check"
"$tmp/check/openab" --version
(cd "$tmp" && shasum -a 256 "$archive" >SHA256SUMS)

# The SoloCrew app pins both.
echo "archive: $archive"
echo "sha256:  $(cut -d' ' -f1 "$tmp/SHA256SUMS")"

if $dry_run; then
  echo "dry run: nothing published"
  exit 0
fi
gh release create "$tag" -R "$repo" --target "$head" --prerelease --title "$tag" \
  --notes "macOS arm64 build of dogfood at $(git rev-parse --short HEAD)" \
  "$tmp/$archive" "$tmp/SHA256SUMS"

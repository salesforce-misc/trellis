#!/usr/bin/env bash
# Builds the x86_64 libraries ruby-builder's Intel macOS Ruby links, so that
# Ruby runs under Rosetta on an Apple silicon runner (release.yml's
# x86_64-darwin gem check).
#
# usage: arch -x86_64 darwin-x86-ruby-libs.sh
#
# That Ruby links Homebrew's gmp and libyaml by absolute path under
# /usr/local/opt, where Intel Homebrew would have put them. Apple silicon
# runners have no Intel Homebrew, and Homebrew no longer ships Intel bottles,
# so this builds both from their release tarballs (checked against pinned
# sha256 digests) into those prefixes. gmp is configured for generic x86_64,
# not the CPU Rosetta reports. openssl@3, which only the openssl
# extension links, is left out: nothing the check runs requires it.
set -euo pipefail

if [ "$(uname -s)/$(uname -m)" != Darwin/x86_64 ]; then
  echo "darwin-x86-ruby-libs: run under arch -x86_64 on macOS, not $(uname -s) $(uname -m)" >&2
  exit 1
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
jobs="$(sysctl -n hw.ncpu)"

# build <name> <url> <sha256> <prefix> <configure args...>
build() {
  local name="$1" url="$2" sha="$3" prefix="$4"
  shift 4
  curl -sSfL --retry 3 -o "$work/$name.tar" "$url"
  echo "$sha  $work/$name.tar" | shasum -a 256 --check --quiet
  mkdir -p "$work/$name"
  tar -xf "$work/$name.tar" -C "$work/$name" --strip-components 1
  sudo mkdir -p "$prefix"
  sudo chown "$(id -u)" "$prefix"
  (
    cd "$work/$name"
    ./configure --prefix="$prefix" --disable-static "$@" >"$work/$name.log" 2>&1 ||
      { cat "$work/$name.log" >&2; exit 1; }
    make -j"$jobs" install >>"$work/$name.log" 2>&1 ||
      { cat "$work/$name.log" >&2; exit 1; }
  )
  file "$prefix"/lib/*.dylib >&2
}

build gmp https://ftp.gnu.org/gnu/gmp/gmp-6.3.0.tar.xz \
  a3c2b80201b89e68616f4ad30bc66aee4927c3ce50e33929ca819d5c43538898 \
  /usr/local/opt/gmp \
  --build="x86_64-apple-darwin$(uname -r)" --host="x86_64-apple-darwin$(uname -r)"
build libyaml https://github.com/yaml/libyaml/releases/download/0.2.5/yaml-0.2.5.tar.gz \
  c642ae9b75fee120b2d96c712538bd2cf283228d2337df2cf2988e3c02678ef4 \
  /usr/local/opt/libyaml

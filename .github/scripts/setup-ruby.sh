#!/usr/bin/env bash
# Installs the Ruby version a .tool-versions file pins, from ruby/ruby-builder's
# prebuilt builds (the same builds ruby/setup-ruby installs), checked against
# the sha256 digest GitHub records for the release asset.
#
# Vendored as a script rather than using ruby/setup-ruby because the org's
# Actions policy allows only a curated set of third-party actions (see
# .github/actions/rust-toolchain/action.yml), and whether setup-ruby is on it
# couldn't be confirmed. The same reasoning as setup-beam.sh.
#
# usage: setup-ruby.sh <.tool-versions>
#
# The builds aren't relocatable: they're configured with the prefix
# $RUNNER_TOOL_CACHE/Ruby/<version>/<arch> (their scripts' shebangs and the
# interpreter's library path point there), so that's where this puts them,
# as setup-ruby does. Puts the bin directory on $GITHUB_PATH when run in
# Actions, and prints it either way. The OS build flavor defaults to this
# machine's (`ubuntu-24.04` on ubuntu-latest, `darwin` on macOS);
# SETUP_RUBY_OS overrides it. The architecture is this machine's: x86_64
# anywhere, or arm64 on macOS. The macOS builds link Homebrew's gmp, libyaml
# and openssl@3 by absolute path, which GitHub's macOS images preinstall.
# GITHUB_TOKEN, if set, authenticates the one GitHub API call.
set -euo pipefail

tool_versions="${1:?usage: setup-ruby.sh <.tool-versions>}"

version="$(awk '$1 == "ruby" { print $2 }' "$tool_versions")"
if [ -z "$version" ]; then
  echo "setup-ruby: $tool_versions must pin ruby" >&2
  exit 1
fi

if [ -z "${SETUP_RUBY_OS:-}" ]; then
  if [ "$(uname -s)" = Darwin ]; then
    SETUP_RUBY_OS=darwin
  else
    # shellcheck disable=SC1091
    . /etc/os-release
    SETUP_RUBY_OS="${ID}-${VERSION_ID}"
  fi
fi
case "$(uname -s)/$(uname -m)" in
  */x86_64) arch=x64 ;;
  Darwin/arm64) arch=arm64 ;;
  *)
    echo "setup-ruby: only x86_64, or arm64 macOS, is supported (CI's runners), not $(uname -s) $(uname -m)" >&2
    exit 1
    ;;
esac

tool_cache="${RUNNER_TOOL_CACHE:-/opt/hostedtoolcache}"
prefix="$tool_cache/Ruby/$version/$arch"
tag="ruby-$version"
asset="ruby-$version-$SETUP_RUBY_OS-$arch.tar.gz"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# bash 3.2 (macOS) treats "${auth[@]}" on an empty array as unbound under -u.
auth=()
if [ -n "${GITHUB_TOKEN:-}" ]; then
  auth=(-H "Authorization: Bearer $GITHUB_TOKEN")
fi
expected="$(
  curl -sSfL ${auth[@]+"${auth[@]}"} -H "Accept: application/vnd.github+json" \
    "https://api.github.com/repos/ruby/ruby-builder/releases/tags/$tag" |
    jq -r --arg name "$asset" '.assets[] | select(.name == $name) | .digest'
)"
case "$expected" in
  sha256:*) expected="${expected#sha256:}" ;;
  *)
    echo "setup-ruby: no sha256 digest for $asset in ruby-builder's $tag release" >&2
    exit 1
    ;;
esac

curl -sSfL -o "$work/ruby.tar.gz" \
  "https://github.com/ruby/ruby-builder/releases/download/$tag/$asset"
# Compared here, not with `--check`: macOS 15 ships a `sha256sum` that has no
# long options.
if command -v shasum >/dev/null; then
  actual="$(shasum -a 256 "$work/ruby.tar.gz")"
else
  actual="$(sha256sum "$work/ruby.tar.gz")"
fi
actual="${actual%% *}"
if [ "$actual" != "$expected" ]; then
  echo "setup-ruby: $asset has sha256 $actual, not the $expected GitHub records" >&2
  exit 1
fi

# The tarball holds a single `<arch>/` directory, the prefix's last component.
mkdir -p "$(dirname "$prefix")"
rm -rf "$prefix"
tar -xzf "$work/ruby.tar.gz" -C "$(dirname "$prefix")"
"$prefix/bin/ruby" --version >&2

echo "$prefix/bin"
if [ -n "${GITHUB_PATH:-}" ]; then
  echo "$prefix/bin" >>"$GITHUB_PATH"
fi

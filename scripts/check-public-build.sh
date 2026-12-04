#!/usr/bin/env bash
# Check that a committed source snapshot builds without credentials, a
# sibling checkout, or existing Go caches. No repository is published.
set -euo pipefail

if (( $# > 1 )); then
  echo "usage: bash scripts/check-public-build.sh [git-ref]" >&2
  exit 2
fi
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
revision=$(git -C "$root" rev-parse --verify --end-of-options "${1:-HEAD}^{commit}")
work=$(mktemp -d "${TMPDIR:-/tmp}/svcforge-public-build.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
mkdir -p "$work/src" "$work/home" "$work/mod" "$work/cache" "$work/tmp"
git -C "$root" archive "$revision" | tar -xf - -C "$work/src"

# Deliberately allow only the public Go module proxy. Do not inherit GH_TOKEN,
# SSH_AUTH_SOCK, git settings, private proxies, or a local workspace.
cd "$work/src"
run_go() {
  env -i PATH="$PATH" HOME="$work/home" TMPDIR="$work/tmp" \
    GOWORK=off GOTOOLCHAIN=local GOENV=off GOFLAGS=-modcacherw \
    GOMODCACHE="$work/mod" GOCACHE="$work/cache" \
    GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org \
    GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_TERMINAL_PROMPT=0 \
    go "$@"
}
echo "Checking committed snapshot $revision with empty module and build caches"
run_go mod download
run_go build ./...
run_go test -count=1 -timeout=150s ./...
test ! -e go.work
test "$(git -C "$root" show "$revision:go.mod")" = "$(cat go.mod)"
test "$(git -C "$root" show "$revision:go.sum")" = "$(cat go.sum)"

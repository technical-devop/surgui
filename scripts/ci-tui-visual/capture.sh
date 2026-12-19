#!/usr/bin/env bash
# CI-only: reconstruct the product's pinned source; never build an installer.
set -euo pipefail
: "${GITHUB_WORKSPACE:?}" "${RUNNER_TEMP:?}" "${GITHUB_ENV:?}"
root="$GITHUB_WORKSPACE"
stage="$(mktemp -d "$RUNNER_TEMP/surgui-tui-visual.XXXXXXXX")"
mkdir -p "$stage/src" "$stage/home" "$stage/output" "$stage/artifact" "$stage/tmp"
printf 'SURGUI_VISUAL_STAGE=%s\n' "$stage" >> "$GITHUB_ENV"
version="$(tr -d ' \t\r\n' < "$root/third-party/surge/SURGE_VERSION")"
sha="$(tr -d ' \t\r\n' < "$root/third-party/surge/SURGE_SHA256")"
[[ "$version" == v0.13.1 && "$sha" =~ ^[0-9a-f]{64}$ ]]
curl --fail --silent --show-error --location --retry 3 --connect-timeout 15 --max-time 300 \
  "https://codeload.github.com/SurgeDM/Surge/tar.gz/refs/tags/${version}" -o "$stage/surge.tar.gz"
printf '%s  %s\n' "$sha" "$stage/surge.tar.gz" | sha256sum --check --status
tar -xzf "$stage/surge.tar.gz" -C "$stage/src" --strip-components=1
test -f "$stage/src/go.mod"
cmp -s "$stage/src/LICENSE" "$root/src-tauri/resources/Surge-LICENSE"
cd "$stage/src"
for patch in surge-bind-loopback surge-collision-naming surge-collision-replace surge-collision-prompt surge-state-lock surge-attempt-lifecycle; do
  file="$root/third-party/surge/$patch.patch"
  if grep -q '^diff --git ' "$file"; then
    echo 'Unexpected patch format; refusing potentially skipped hunks' >&2
    exit 1
  fi
  git apply --check --verbose "$file"
  git apply --verbose "$file"
done
cp "$root/scripts/ci-tui-visual/ci_tui_visual_test.go" internal/tui/ci_tui_visual_test.go
# Limit inherited environment and disable direct module downloads. The outer
# timeout includes compilation; go's own timeout covers execution of the test.
env -i PATH="$PATH" HOME="$stage/home" TMPDIR="$stage/tmp" \
  XDG_CONFIG_HOME="$stage/home/config" XDG_DATA_HOME="$stage/home/data" \
  XDG_CACHE_HOME="$stage/home/cache" GOCACHE="$stage/home/go-cache" \
  GOPATH="$stage/home/go" GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org \
  GOTOOLCHAIN=local TERM=xterm-256color COLORTERM=truecolor CLICOLOR_FORCE=1 \
  GITHUB_WORKSPACE="$root" RUNNER_TEMP="$RUNNER_TEMP" \
  SURGUI_TUI_VISUAL_OUT="$stage/output" SURGUI_TUI_VISUAL_SURGE_VERSION="$version" \
  SURGUI_TUI_VISUAL_SURGE_SHA256="$sha" \
  timeout --signal=TERM --kill-after=15s 12m \
  go test -count=1 -v -run '^TestCITUIVisualProof$' -timeout 5m ./internal/tui

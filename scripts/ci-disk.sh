#!/usr/bin/env bash
# CI disk-use diagnostic: where the hosted runner's disk went. Never fails the build.
# usage: scripts/ci-disk.sh <label>
echo "== disk use after: ${1:-checkpoint}"
df -h / /dev/shm 2>/dev/null || true
du -sh target/* 2>/dev/null | sort -rh | head -12 || true
du -sh "${RUNNER_TEMP:-/tmp}" /tmp ~/.cargo/registry ~/.rustup 2>/dev/null || true
exit 0

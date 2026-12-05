#!/usr/bin/env bash
set -euo pipefail
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
for module in "$@"; do
  mkdir "$scratch/$module"
  cp -R "$module/." "$scratch/$module/"
  (
    cd "$scratch/$module"
    export GOWORK=off
    unset PAYOUT_TEST_DATABASE PAYOUT_TEST_SCHEMA PAYOUT_TEST_REDIS PAYOUT_TEST_EMULATOR PAYOUT_TEST_REAL_RDS_CONFIG
    echo "=== $module (isolated) ==="
    "${GO:-go}" build ./...
    "${GO:-go}" test -race ./...
  )
done

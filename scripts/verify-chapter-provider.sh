#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cp "$root"/scripts/testdata/chapter-provider/* "$scratch/"
cd "$scratch"
export GOWORK=off
go mod edit -replace "github.com/colony-2/jobdb=$root"
go test -mod=mod -count=1 -v .

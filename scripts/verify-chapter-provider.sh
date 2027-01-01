#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cp "$root"/scripts/testdata/chapter-provider/* "$scratch/"
sed '1s/^package remote$/package provider/' "$root/pkg/jobdb/runtime/remote/interlude_http_cases_test.go" > "$scratch/interlude_http_cases_test.go"
cd "$scratch"
export GOWORK=off
if [[ $# -eq 0 ]]; then
  go mod edit -replace "github.com/colony-2/jobdb=$root"
  go test -mod=mod -count=1 -v .
else
  go mod edit -require "github.com/colony-2/jobdb@$1"
  go mod download -json github.com/colony-2/jobdb
  go mod tidy
  go mod verify
  go test -mod=readonly -count=1 -v .
fi

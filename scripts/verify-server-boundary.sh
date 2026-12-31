#!/usr/bin/env bash
set -euo pipefail
export GOWORK=off

for tags in '' integration; do
    packages=$(go list -mod=readonly -deps -test -tags "$tags" ./... ./scripts/testdata/owning-cell-consumer ./scripts/testdata/retained-read-compatibility)
    if grep -Eq '(^|[[:space:]])github\.com/colony-2/(jobdb-client(/|[[:space:]]|$)|jobdb/(pkg/workflow|cmd/jobdb)(/|[[:space:]]|$))' <<< "$packages"; then
        printf '%s\n' 'outbound SDK or combined command in Server package graph' >&2
        exit 1
    fi
done
modules=$(go list -mod=readonly -m all)
if grep -Eq '^github\.com/colony-2/jobdb-client([[:space:]]|$)' <<< "$modules"; then
    printf '%s\n' 'Client in Server module graph' >&2
    exit 1
fi

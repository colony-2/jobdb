#!/usr/bin/env bash
set -euo pipefail

root=$(cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"
suite=${1:?usage: verify-owning-cell.sh integration\|race evidence-directory}
mkdir -p -- "${2:?missing evidence directory}"
evidence=$(cd -- "$2" && pwd)
core=github.com/colony-2/jobdb/pkg/jobdb/runtime/core
fixture=example.com/jobdb-owning-cell-consumer
cp -- scripts/owning-cell-cases.json "$evidence/owning-cell-cases.json"

check() {
    local kind=$1 package=$2
    shift 2
    local log="$evidence/owning-cell-$kind.jsonl" status=0
    printf 'Command:'; printf ' %q' "$@"; printf '\n'
    "$@" > "$log" || status=$?
    cat "$log"
    if (( status != 0 )); then return "$status"; fi
    python3 "$root/scripts/check-owning-cell-tests.py" "$kind" "$package" "$log"
}

case "$suite" in
    integration)
        check core "$core" go test -json -count=1 -timeout=3m -run '^TestCoreOwningCellConfiguration(LeaseChecks|Deadline|InFlightLeaseLoss)$' ./pkg/jobdb/runtime/core
        scratch=$(mktemp -d)
        trap 'rm -rf -- "$scratch"' EXIT
        cp -R -- scripts/testdata/owning-cell-consumer/. "$scratch/"
        cd "$scratch"
        export GOWORK=off GOFLAGS=
        go mod init "$fixture"
        go mod edit -require=github.com/colony-2/jobdb@v0.0.0 -replace="github.com/colony-2/jobdb=$root"
        check fixture "$fixture" go test -mod=mod -json -count=1 -timeout=3m -run '^TestOwningCellAdapter' .
        JOBDB_FIXTURE_EXPECT_VERSION=candidate go run -mod=readonly ./cmd/identity | tee "$evidence/owning-cell-linked-module.json"
        ;;
    race)
        check race "$core" go test -race -json -count=1 -timeout=3m -run '^TestCoreOwningCellConfigurationInFlightLeaseLoss$' ./pkg/jobdb/runtime/core
        ;;
    *) printf 'Unknown suite: %s\n' "$suite" >&2; exit 2 ;;
esac

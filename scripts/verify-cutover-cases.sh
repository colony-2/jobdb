#!/usr/bin/env bash
set -euo pipefail
export GOWORK=off
mode=${1:?expected integration or race}
evidence=${2:?expected evidence directory}
mkdir -p "$evidence"
module=github.com/colony-2/jobdb

verify() {
    local package=$1 name=$2 count=$3
    shift 3
    local -a flags=() cases=() parents=()
    while [[ $1 != -- ]]; do flags+=("$1"); shift; done
    shift
    local test
    for test; do
        cases+=("$module/$package:$test")
        parents+=("${test%%/*}")
    done
    local names log
    names=$(printf '%s\n' "${parents[@]}" | sort -u | paste -sd '|')
    log="$evidence/$name.jsonl"
    local -a command=(go test -mod=readonly -json -count="$count" -timeout=5m -run "^($names)$" "${flags[@]}" "./$package")
    printf 'Command:'; printf ' %q' "${command[@]}"; printf '\n'
    "${command[@]}" | tee "$log"
    python3 scripts/check-server-test-events.py "$log" "$count" "${cases[@]}"
}

append_cases=()
for backend in toy sqlite; do
    for test in concurrent-first-creator per-call-cap-and-worker-lease worker-chapter-permanently-closes-prefix schema-budget-availability-and-discovery validation; do
        append_cases+=("TestStartOrAppendConformance/$backend/$test")
    done
done

case "$mode" in
integration)
    verify pkg/jobdb/runtime/core submission-wide-instants 1 -- \
        TestSubmissionAvailabilityPreservesWideInstants/http=false/year=1 \
        TestSubmissionAvailabilityPreservesWideInstants/http=false/year=2300 \
        TestSubmissionAvailabilityPreservesWideInstants/http=false/year=9999

    metadata=()
    for backend in toy sqlite; do
        for surface in native-go tenant-http project-http; do
            for authority in in-scope cross-tenant wrong-cell legacy-detail-only; do
                metadata+=("TestJobExtendedMetadataReadScope/$backend/$surface/$authority")
            done
            if [[ $surface != native-go ]]; then
                metadata+=("TestJobExtendedMetadataHTTPAttestedProjection/$backend/$surface")
            fi
        done
    done
    metadata+=(TestJobExtendedMetadataHTTPUnsupportedBackend/tenant-http TestJobExtendedMetadataHTTPUnsupportedBackend/project-http)
    verify pkg/jobdb/metadataconformance metadata 1 -- "${metadata[@]}"
    verify pkg/jobdb/runtime/remote long-poll 1 -- \
        TestLongPollHTTP/tenant TestLongPollHTTP/project TestLongPollCancellationHTTP/list TestLongPollCancellationHTTP/poll
    verify pkg/jobdb/runtime/remote lease-list 1 -- TestPublishedLastLeaseUpdateLists/tenants TestPublishedLastLeaseUpdateLists/projects
    verify pkg/jobdb/runtime/core append-native 1 -tags=integration -- \
        TestAppendRecoversWinningChapter TestAppendRejectsCompetingStarts TestAppendRejectsMismatchedStartFacts TestAppendLiveClaimConcurrentFirstCreator TestCoreLongPoll
    verify pkg/jobdb/jobid job-id 1 -tags=integration -- TestJobIDEncoding TestJobIDNew
    verify pkg/jobdb/runtime/sqlite ordering-native 1 -tags=integration -- \
        TestLongPollPhaseA TestLongPollPhaseB TestLastLeaseUpdateFormat14Upgrade TestGoalMigrationConvertsPreservingRetainedState \
        TestJobIDCoreRuntime TestJobIDLegacyRestartReservation TestAppendRecoveryAfterReopen TestAppendLegacyChainAndOrdering
    verify pkg/jobdb/runtime/toy/internal/toyimpl append-toy 1 -tags=integration -- \
        TestJobIDToyGeneratorOverride TestAppendRecoversCreatorPublication TestAppendExpiredClaimsPreserveStateAndCrashCounter TestAppendClaimPollingPreservesPredecessorWait
    verify pkg/jobdb/runtimetest append-conformance 1 -tags=integration -- "${append_cases[@]}"
    verify pkg/jobdb/runtimetest crash-concern 3 -tags=integration -run '^TestBuiltInRuntimeConformance$/^crash_concern_excludes_ready_work$' -- \
        TestBuiltInRuntimeConformance/crash_concern_excludes_ready_work/toy TestBuiltInRuntimeConformance/crash_concern_excludes_ready_work/sqlite
    ;;
race)
    verify pkg/jobdb/runtimetest append-conformance 3 -race -- "${append_cases[@]}"
    verify pkg/jobdb/runtime/sqlite submission-race 3 -race -- \
        TestSubmissionCreationRetryBoundaries TestSubmissionCreationGeneratedOrphan TestSubmissionCreationRejectsUnboundLegacyHistory \
        TestSubmissionCreationGeneratedRetirementBeforePublication TestSubmissionCreationFormat16Upgrade TestSubmissionCreationRejectsIncompatibleFormat16 \
        TestSubmissionCreationMalformedArtifactsLeaveNoReservation TestAppendRetirementAfterClaim TestCells
    verify pkg/jobdb/runtime/remote handler-race 3 -race -- \
        TestLongPollHTTP/tenant TestLongPollHTTP/project TestLongPollCancellationHTTP/list TestLongPollCancellationHTTP/poll \
        TestPublishedLastLeaseUpdateLists/tenants TestPublishedLastLeaseUpdateLists/projects
    ;;
*) printf 'Unknown suite: %s\n' "$mode" >&2; exit 2 ;;
esac

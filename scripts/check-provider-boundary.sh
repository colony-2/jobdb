#!/usr/bin/env bash
set -euo pipefail
export GOWORK=off
root=github.com/colony-2/jobdb/pkg/jobdb
for provider in sqlite toy; do
  tree="$root/runtime/$provider"
  imports=$(go list -f '{{range .Imports}}{{println .}}{{end}}' "$tree/...")
  forbidden=$(printf '%s\n' "$imports" | awk -v tree="$tree" -v root="$root" '
    index($0, "github.com/colony-2/jobdb/")==1 && $0!=tree && index($0, tree "/")!=1 &&
      $0!=root && $0 !~ ("^" root "/(blobstore|clientpayload|configuration|jobid|projectcatalog|provider/[^/]+|runtime/(cellstate|core)|secrets/providers)$") {print}')
  if [[ -n "$forbidden" ]]; then printf '%s imports forbidden packages:\n%s\n' "$provider" "$forbidden" >&2; exit 1; fi
done
neutral=$(go list -deps "$root" "$root/runtime/core" "$root/configuration" "$root/projectcatalog")
if grep -E '(modernc.org/sqlite|/runtime/(sqlite|toy)(/|$)|postgres)' <<<"$neutral"; then exit 1; fi
modules=$(go list -m all)
if grep -Ei 'postgres|pgjobdb|github.com/jackc/pgx(/| |$)' <<<"$modules"; then exit 1; fi
graph=$(go mod graph)
if grep -E '^github\.com/colony-2/jobdb github\.com/lib/pq@' <<<"$graph"; then
  printf 'JobDB must not require github.com/lib/pq directly\n' >&2
  exit 1
fi
packages=$(go list -deps -test ./...)
if grep -Ei 'postgres|pgjobdb|github.com/(lib/pq|jackc/pgx)(/| |$)' <<<"$packages"; then exit 1; fi
pq_module=$(grep -E '^github\.com/lib/pq ' <<<"$modules" || true)
if [[ -n "$pq_module" ]]; then
  printf 'Transitive module metadata only (not compiled): %s\n' "$pq_module" >&2
fi

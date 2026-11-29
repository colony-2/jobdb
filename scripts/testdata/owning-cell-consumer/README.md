# Owning-cell configuration adapter fixture

The fixture uses exported JobDB APIs only. It issues direct job and task leases,
gets real tokens through each consumer server, and inspects raw configuration
HTTP responses. The checks require exact named cases, not just a zero exit status.

The native hook runs `bash scripts/verify-owning-cell.sh integration <evidence>`
and `bash scripts/verify-owning-cell.sh race <evidence>` on the candidate. The
integration script copies this source into a separate module (`GOWORK=off`) with
a candidate-only local replacement. `cmd/identity` uses a normal Go executable
so `jobdb.CurrentBuildInfo()` can inspect the linked dependency.

## Run after merge

Use the **full commit from the merge record**, not the candidate or a branch
name. Fetch `refs/heads/main` from the designated upstream, record the source
and fetched tip, and require `git merge-base --is-ancestor <merged> <tip>`.
Record and resolve any transport rewrite before claiming upstream reachability.

From the checked-out merged source, run the following with `MERGED` set to that
full hash. The direct proxy mode obtains Git origin information. Retain the
generated records for review.

```sh
set -eu
repo=$PWD
module=github.com/colony-2/jobdb
scratch=$(mktemp -d)
cp -R scripts/testdata/owning-cell-consumer/. "$scratch/"
cd "$scratch"
export GOMODCACHE="$scratch/module-cache" GOWORK=off GOFLAGS=
export GOPROXY=direct
mkdir "$GOMODCACHE"
go version > go-version.txt
go mod init example.com/jobdb-owning-cell-consumer
go list -m -json "$module@$MERGED" > resolved.json
version=$(python3 -c 'import json; print(json.load(open("resolved.json"))["Version"])')
go mod download -json "$module@$version" > downloaded.json
python3 - "$module" "$MERGED" "$version" <<'PY'
import json
import re
import sys

path, commit, version = sys.argv[1:]
for name in ('resolved.json', 'downloaded.json'):
    data = json.load(open(name))
    assert (data['Path'], data['Version'], data['Origin']['Hash']) == (path, version, commit), data
    if name == 'downloaded.json':
        for key in ('Sum', 'GoModSum'):
            assert re.fullmatch(r'h1:[A-Za-z0-9+/]{43}=', data[key]), data
PY
go mod edit -require="$module@$version"
go test -mod=mod -json -count=1 -run '^TestOwningCellAdapter' . > fixture.jsonl
python3 "$repo/scripts/check-owning-cell-tests.py" fixture example.com/jobdb-owning-cell-consumer fixture.jsonl
go mod edit -json > go-mod.json
go list -mod=readonly -m -json "$module" > selected.json
python3 - "$module" "$version" <<'PY'
import json
import sys

path, version = sys.argv[1:]
mod = json.load(open('go-mod.json'))
selected = json.load(open('selected.json'))
assert not mod.get('Replace') and not selected.get('Replace')
assert any((req['Path'], req['Version']) == (path, version) for req in mod['Require'])
assert (selected['Path'], selected['Version']) == (path, version)
PY
JOBDB_FIXTURE_EXPECT_VERSION="$version" go run -mod=readonly ./cmd/identity > linked.json
```

Give root the full merged hash, confirmed upstream tip, module version, both
Go checksums, and the native hook, ancestry, module and named-fixture records.

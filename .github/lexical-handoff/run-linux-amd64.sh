#!/usr/bin/env bash
set -euo pipefail
umask 077

refuse() { printf 'Lexical handoff diagnostic refused: %s\n' "$1" >&2; exit 1; }

# Designed for a fresh GitHub-hosted runner, not a workstation or an active host.
[[ ${GITHUB_ACTIONS:-} == true && ${GITHUB_EVENT_NAME:-} == workflow_dispatch ]] || refuse 'manual GitHub Actions dispatch required'
[[ ${GITHUB_REF:-} == refs/heads/diagnostics/460-lexical-handoff ]] || refuse 'unexpected branch'
[[ $(uname -s) == Linux && $(uname -m) == x86_64 ]] || refuse 'Linux/x86_64 runner required'
[[ $(go env GOHOSTOS)/$(go env GOHOSTARCH)/$(go env GOVERSION) == linux/amd64/go1.25.0 ]] || refuse 'native Go 1.25.0 executable required'
[[ -n ${GITHUB_WORKSPACE:-} && $PWD == "$GITHUB_WORKSPACE/mycel" ]] || refuse 'unexpected source directory'

diagnostics=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
patch=$diagnostics/lexical-handoff-trace.patch
export MYCEL_API_ROOT="$GITHUB_WORKSPACE/mycel-api"
export GOWORK=off GOTOOLCHAIN=local GOFLAGS='-mod=readonly -buildvcs=false'
[[ $(git rev-parse HEAD) == 073879a10cb745baa3eaa065f4fe85d3f55d84db ]]
[[ $(git rev-parse 'HEAD^{tree}') == fbd2241245a2e8d715981c51f293e30ef59099ae ]]
[[ $(git -C "$MYCEL_API_ROOT" rev-parse HEAD) == 8db6d331bc9be87ad514d1d95566841d5e24142d ]]
[[ -z $(git status --porcelain) && -z $(git -C "$MYCEL_API_ROOT" status --porcelain) ]]

out="$RUNNER_TEMP/lexical-handoff-evidence"
mkdir "$out"
raw=$(mktemp -d "$RUNNER_TEMP/lexical-handoff-raw.XXXXXXXX")
export TMPDIR="$raw/fixture-tmp"
mkdir "$TMPDIR"
{
    printf 'run_id=%s\nattempt=%s\ndiagnostic_commit=%s\ndaemon=%s\ndaemon_tree=%s\napi=%s\n' \
        "$GITHUB_RUN_ID" "$GITHUB_RUN_ATTEMPT" "$GITHUB_SHA" "$(git rev-parse HEAD)" \
        "$(git rev-parse 'HEAD^{tree}')" "$(git -C "$MYCEL_API_ROOT" rev-parse HEAD)"
    printf 'runner_image=%s\nrunner_image_version=%s\ncpu_count=%s\n' "${ImageOS:-unknown}" "${ImageVersion:-unknown}" "$(nproc)"
    uname -smr
    go version
    printf 'cgo_enabled=%s\n' "$(go env CGO_ENABLED)"
    java -version 2>&1
    sha256sum "$patch"
} > "$out/provenance.txt"

# Generate with the repository's normal pins, but never invoke Docker fallback.
make generate-proto antlr-jar > "$raw/prepare.log" 2>&1
printf '%s  %s\n' bc13a9c57a8dd7d5196888211e5ede657cb64a3ce968608697e4f668251a8487 bin/antlr-4.13.1-complete.jar | sha256sum -c -
(cd internal/query/gql/antlr; java -jar ../../../../bin/antlr-4.13.1-complete.jar -Dlanguage=Go -visitor -no-listener -package generated -o generated MycelGQL.g4) >> "$raw/prepare.log" 2>&1
find internal/gen internal/query/gql/antlr/generated -type f -exec sha256sum {} + | LC_ALL=C sort > "$out/generated.sha256"

git apply --check "$patch"
git apply "$patch"
git diff --check
mapfile -t modified < <(git diff --name-only)
[[ ${#modified[@]} -eq 2 && ${modified[0]} == internal/daemon/app/lexical_async.go && ${modified[1]} == internal/daemon/app/lexical_raft_test.go ]]
sha256sum "${modified[@]}" > "$out/instrumented.sha256"

# Preserve the first failed invocation. Full app-package ordering first, then
# at most twelve fresh focused processes; no retry or timeout changes.
readonly target=TestClusteredNewDomainLexicalIndexWithoutRebuild
run_case() {
    local name=$1 rc=0
    shift
    go test -p 1 -count=1 -json "$@" ./internal/daemon/app > "$raw/$name.jsonl" 2> "$raw/$name.stderr" || rc=$?
    # Upload only the targeted synthetic fixture's events and a safe summary
    # of other failures. Do not upload raw package logs or any fixture data.
    python3 "$diagnostics/select-lexical-events.py" "$raw/$name.jsonl" "$out" "$name" "$rc" || return 1
    return "$rc"
}
run_case app-package -timeout=3m || exit "$?"
for i in $(seq -w 1 12); do
    run_case "focused-$i" -timeout=40s -run "^${target}$" || exit "$?"
done

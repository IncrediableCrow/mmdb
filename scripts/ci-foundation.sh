#!/usr/bin/env bash
# Одинаковый локальный и CI прогон с сохранением результатов каждого шага.
set -u -o pipefail
cd "$(dirname "$0")/.."
logs=${MMDB_CI_LOG_DIR:-"$PWD/.build/ci-logs"}
mkdir -p "$logs" || exit 1
export TMPDIR=${TMPDIR:-"$PWD/.build/tmp"}
export GOCACHE=${GOCACHE:-"$PWD/.build/go-cache"}
export GOMODCACHE=${GOMODCACHE:-"$PWD/.build/gomod"}
mkdir -p "$TMPDIR" "$GOCACHE" "$GOMODCACHE" || exit 1

{
    go version
    uname -smr
    cat /etc/os-release
    printf 'CPU: '
    nproc
    free -m
    df -h "$PWD" "$TMPDIR"
} > "$logs/environment.log" 2>&1
cat "$logs/environment.log"

failed=0
run() {
    local name=$1
    shift
    printf '\n=== %s ===\n' "$name"
    local status=0
    "$@" 2>&1 | tee "$logs/$name.log" || status=$?
    printf '%s exit=%s\n' "$name" "$status" | tee -a "$logs/results.log"
    if (( status != 0 )); then failed=1; fi
}
: > "$logs/results.log"
run verification make verify
run documentation make docs
run build make go
run recovery-cli python3 -B packaging/bootstrap/test-managed-recovery.py
run native-harness python3 -B packaging/bootstrap/test-native-qualification.py
run bench python3 -B packaging/bench/test_bench.py
run test go test -short -json ./...
run vet go vet ./...
run race go test -short -race -json ./...
run modules go mod verify
run gcs env GOFLAGS=-short make gcs-test

python3 - "$logs" <<'PY' | tee "$logs/summary.txt"
import json
import pathlib
import sys
root = pathlib.Path(sys.argv[1])
print(root.joinpath("results.log").read_text(), end="")
for phase in ("test", "race"):
    for line in (root / f"{phase}.log").read_text().splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if event.get("Action") == "fail":
            print(f"{phase}: {event.get('Package', '?')} {event.get('Test', '(package)')} ({event.get('Elapsed', '?')} s)")
PY
summary_status=$?
if (( summary_status != 0 )); then failed=1; fi
if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
    cat "$logs/summary.txt" >> "$GITHUB_STEP_SUMMARY" || failed=1
fi
exit "$failed"

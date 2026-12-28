#!/usr/bin/env bash
# Crash real worker processes and check that every task still finishes.
# Usage: scripts/local_failure.sh [workflow runs, 4 tasks each; default 25, max 250]
set -euo pipefail
cd "$(dirname "$0")/.."

runs="${1:-25}"
out_dir="benchmarks/local/results"
bin="$(mktemp -d)"
trap 'rm -rf "$bin"' EXIT

docker compose up -d --wait postgres redis
go build -tags faultinject -o "$bin/" ./cmd/api ./cmd/worker ./cmd/bench
BENCH_COMMIT="$(git describe --always --dirty)"
BENCH_DOCKER="$(docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes')"
export BENCH_COMMIT BENCH_DOCKER

run() {
	local scenario="$1" file="$bin/result.json"
	shift
	echo "== $scenario, $((runs * 4)) tasks" >&2
	"$bin/bench" -bin "$bin" -scenario "$scenario" -runs "$runs" "$@" > "$file"
	mv "$file" "$out_dir/failure-$scenario-$((runs * 4)).json"
}

# Each crashed worker dies at its first message or outbox claim.
run after_receive -workers 12 -crash 8 -task-duration 20ms
run after_outbox_claim -workers 8 -crash 4 -task-duration 20ms
run kill_workers -workers 4 -crash 2 -task-duration 200ms

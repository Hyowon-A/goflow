#!/usr/bin/env bash
# Measure throughput with 1, 2, 4 and 8 separate worker processes.
# Usage: scripts/local_benchmark.sh [runs per repetition] [repetitions]
set -euo pipefail
cd "$(dirname "$0")/.."

runs="${1:-1000}"
repeat="${2:-5}"
out_dir="benchmarks/local/results"
bin="$(mktemp -d)"
trap 'rm -rf "$bin"' EXIT

docker compose up -d --wait postgres redis
go build -o "$bin/" ./cmd/api ./cmd/worker ./cmd/bench
BENCH_COMMIT="$(git describe --always --dirty)"
BENCH_DOCKER="$(docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes')"
export BENCH_COMMIT BENCH_DOCKER

for workers in 1 2 4 8; do
	echo "== $workers workers" >&2
	"$bin/bench" -bin "$bin" -scenario scale -workers "$workers" -concurrency 16 \
		-runs "$runs" -repeat "$repeat" -warmup 100 -task-duration 10ms -timeout 30m > "$bin/result.json"
	mv "$bin/result.json" "$out_dir/processes-$workers.json"
done

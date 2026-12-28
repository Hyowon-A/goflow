#!/usr/bin/env bash
set -euxo pipefail

out_dir="benchmarks/local/results"
stamp="$(date +%Y%m%d%H%M%S)"

mkdir -p "$out_dir"
trap 'docker compose stop postgres redis' EXIT
docker compose up -d --wait postgres redis

for workers in 1 3 5; do
	go run ./cmd/loadcheck \
		-runs 50 \
		-workers "$workers" \
		-timeout 120s \
		-failure-probability 0 \
		-stream "goflow:tasks:scaling-loadcheck-workers-$workers-$stamp" \
		-tag "local-scaling-loadcheck-workers-$workers" \
		-json > "$out_dir/loadcheck-workers-$workers.json"

	go run ./cmd/recallify \
		-runs 10 \
		-workers "$workers" \
		-timeout 120s \
		-stream "goflow:tasks:scaling-recallify-workers-$workers-$stamp" \
		-tag "local-scaling-recallify-workers-$workers" \
		-json > "$out_dir/recallify-workers-$workers.json"
done

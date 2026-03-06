#!/usr/bin/env bash
set -euo pipefail

# Runs 3 nodes locally without Docker (after `make proto`).
# Usage: ./scripts/run_local.sh

rm -rf ./data
mkdir -p ./data/node1 ./data/node2 ./data/node3

peers="1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003"

go run ./cmd/node --id 1 --addr 127.0.0.1:9001 --peers "$peers" --data ./data/node1 &
go run ./cmd/node --id 2 --addr 127.0.0.1:9002 --peers "$peers" --data ./data/node2 &
go run ./cmd/node --id 3 --addr 127.0.0.1:9003 --peers "$peers" --data ./data/node3 &

wait

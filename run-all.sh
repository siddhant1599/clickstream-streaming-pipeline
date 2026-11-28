#!/bin/sh
set -eu
cd "$(dirname "$0")"
trap 'docker compose down -v' EXIT
docker compose up -d --wait --wait-timeout 90
for project in 0[1-7]-*; do
    printf '\n=== %s ===\n' "$project"
    CLICKSTREAM_KAFKA_READY=1 "./$project/run.sh"
done

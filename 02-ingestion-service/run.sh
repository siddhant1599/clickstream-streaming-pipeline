#!/bin/sh
set -eu
cd "$(dirname "$0")"
if [ "${CLICKSTREAM_KAFKA_READY:-0}" != 1 ]; then
    docker compose -f ../compose.yaml up -d --wait --wait-timeout 90
fi
./mvnw -q package dependency:build-classpath -Dmdep.outputFile=target/classpath.txt
exec java -cp "target/classes:$(cat target/classpath.txt)" teaching.Main

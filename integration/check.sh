#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
broker=$(docker run --rm -d -p 127.0.0.1:9092:9092 apache/kafka:4.2.2)
trap 'docker stop --time 5 "$broker" >/dev/null || true' EXIT
for attempt in {1..30}; do
  if docker exec "$broker" /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server localhost:9092 --create --if-not-exists \
      --topic ledger --partitions 1 --replication-factor 1; then
    mvn --batch-mode --no-transfer-progress test
    exit 0
  fi
  sleep 1
done
docker logs --tail 50 "$broker"
exit 1

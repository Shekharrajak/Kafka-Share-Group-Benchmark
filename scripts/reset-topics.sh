#!/bin/bash
# Delete all leftover sgbench topics from previous runs.
set -euo pipefail
KAFKA_HOME="${KAFKA_HOME:-/Users/srajak/Documents/source_code/kafka_2.13-4.2.0}"
BROKER="${BROKER:-localhost:9092}"
echo "Listing sgbench-* topics..."
TOPICS=$("$KAFKA_HOME/bin/kafka-topics.sh" --list --bootstrap-server "$BROKER" 2>/dev/null | grep '^sgbench-' || true)
if [ -z "$TOPICS" ]; then
  echo "  No leftover topics."
  exit 0
fi
echo "$TOPICS" | while read -r t; do
  echo "  Deleting $t"
  "$KAFKA_HOME/bin/kafka-topics.sh" --delete --topic "$t" --bootstrap-server "$BROKER" 2>/dev/null || true
done
echo "Done."

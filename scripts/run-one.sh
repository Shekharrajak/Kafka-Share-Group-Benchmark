#!/bin/bash
# Run a single scenario by name.
# Usage: ./run-one.sh <scenario-name>
set -euo pipefail
cd "$(dirname "$0")/.."
NAME="${1:?scenario name required (beyond-partition | background-jobs | hot-partition)}"
JAR="build/libs/share-group-benchmark-all.jar"
if [ ! -f "$JAR" ] || [ "$(find src -name '*.java' -newer "$JAR" 2>/dev/null | head -1)" ]; then
  ./gradlew shadowJar -q
fi
./scripts/reset-topics.sh
java -jar "$JAR" scenario --name "$NAME" --bootstrap "${BROKER:-localhost:9092}" --output results

#!/bin/bash
# Build (if needed) and run the full suite.
set -euo pipefail
cd "$(dirname "$0")/.."
JAR="build/libs/share-group-benchmark-all.jar"
if [ ! -f "$JAR" ] || [ "$(find src -name '*.java' -newer "$JAR" 2>/dev/null | head -1)" ]; then
  echo "Building..."
  ./gradlew shadowJar -q
fi
./scripts/reset-topics.sh
java -jar "$JAR" all --bootstrap "${BROKER:-localhost:9092}" --output results

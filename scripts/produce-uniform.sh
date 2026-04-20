#!/bin/bash
# Wrapper around kafka-producer-perf-test.sh for uniform (unkeyed) workloads.
# Usage: ./produce-uniform.sh <topic> <num-records> <record-size> <throughput>
set -euo pipefail
KAFKA_HOME="${KAFKA_HOME:-/Users/srajak/Documents/source_code/kafka_2.13-4.2.0}"
BROKER="${BROKER:-localhost:9092}"
TOPIC="${1:?topic required}"
NUM="${2:?num-records required}"
SIZE="${3:-200}"
RATE="${4:--1}"
"$KAFKA_HOME/bin/kafka-producer-perf-test.sh" \
  --topic "$TOPIC" \
  --num-records "$NUM" \
  --record-size "$SIZE" \
  --throughput "$RATE" \
  --producer-props \
    bootstrap.servers="$BROKER" \
    acks=1 \
    linger.ms=20 \
    batch.size=65536 \
    compression.type=lz4

package com.example.sgbench.consumer;

/** Acknowledgment mode for share group consumers. */
public enum AckMode {
    /** Implicit ACK: next poll() auto-ACCEPTs the previous batch. Druid mode. */
    IMPLICIT,
    /** Explicit per-record ACK after work completes. Strictest, slowest. */
    EXPLICIT_PER_RECORD,
    /** Explicit batch ACK every N records. Flink-fit pattern. */
    EXPLICIT_BATCH
}

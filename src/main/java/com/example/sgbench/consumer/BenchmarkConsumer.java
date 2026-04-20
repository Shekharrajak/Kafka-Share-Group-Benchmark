package com.example.sgbench.consumer;

import com.example.sgbench.metrics.LatencyHistogram;
import com.example.sgbench.metrics.ThroughputMeter;

/**
 * Common interface for traditional and share group consumer pools used in the benchmark.
 * Implementations launch a configurable number of consumer threads, each running its own
 * poll loop, and feed metrics into the shared collectors.
 */
public interface BenchmarkConsumer extends AutoCloseable {

    /** Start N consumer threads. Non-blocking. */
    void start(int instanceCount);

    /** Add more instances at runtime (for elastic scale scenario). */
    void scaleTo(int newInstanceCount);

    /** Signal all instances to stop after their current poll. Returns when all stopped. */
    void stop();

    @Override default void close() { stop(); }

    /** Consumer kind for reporting. */
    String label();

    /** Cumulative stats. */
    ConsumerStats stats();

    /** Per-record processing latency distribution. */
    LatencyHistogram processingLatencyMicros();

    /** End-to-end (produce -> processed) latency distribution. */
    LatencyHistogram endToEndLatencyMicros();

    /** Throughput meter (records/sec time series). */
    ThroughputMeter throughput();
}

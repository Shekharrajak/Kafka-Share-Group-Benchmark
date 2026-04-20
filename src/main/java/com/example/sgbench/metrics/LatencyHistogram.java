package com.example.sgbench.metrics;

import org.HdrHistogram.ConcurrentHistogram;
import org.HdrHistogram.Histogram;

/** Thread-safe wrapper around HdrHistogram for latency tracking. */
public final class LatencyHistogram {
    private static final long MAX_MICROS = 60L * 1000_000L; // 60 seconds
    private final ConcurrentHistogram h = new ConcurrentHistogram(MAX_MICROS, 3);
    private final String name;

    public LatencyHistogram(String name) { this.name = name; }

    public void record(long valueMicros) {
        // clamp to avoid IllegalArgumentException on outliers
        long v = Math.max(0L, Math.min(valueMicros, MAX_MICROS));
        h.recordValue(v);
    }

    public Histogram snapshot() { return h.copy(); }

    public String name() { return name; }
    public long count() { return h.getTotalCount(); }
    public long min() { return h.getTotalCount() == 0 ? 0 : h.getMinValue(); }
    public long max() { return h.getMaxValue(); }
    public long p50() { return h.getValueAtPercentile(50); }
    public long p95() { return h.getValueAtPercentile(95); }
    public long p99() { return h.getValueAtPercentile(99); }
    public long p999() { return h.getValueAtPercentile(99.9); }
    public double mean() { return h.getMean(); }
}

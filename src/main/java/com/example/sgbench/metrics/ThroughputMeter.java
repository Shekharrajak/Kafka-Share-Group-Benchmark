package com.example.sgbench.metrics;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks records-per-second in 1-second buckets keyed by epoch second.
 * Thread-safe; designed for high-frequency increment from many consumer threads.
 */
public final class ThroughputMeter {
    private final ConcurrentSkipListMap<Long, AtomicLong> buckets = new ConcurrentSkipListMap<>();
    private final long startSecond = System.currentTimeMillis() / 1000L;

    public void increment() {
        long sec = System.currentTimeMillis() / 1000L;
        buckets.computeIfAbsent(sec, k -> new AtomicLong()).incrementAndGet();
    }

    public void increment(long count) {
        long sec = System.currentTimeMillis() / 1000L;
        buckets.computeIfAbsent(sec, k -> new AtomicLong()).addAndGet(count);
    }

    /** Returns records/sec for each second since meter creation. */
    public List<long[]> timeSeries() {
        List<long[]> out = new ArrayList<>();
        buckets.forEach((sec, c) -> out.add(new long[]{sec - startSecond, c.get()}));
        return out;
    }

    /** Total records counted. */
    public long total() {
        long t = 0;
        for (AtomicLong v : buckets.values()) t += v.get();
        return t;
    }

    /** Avg rps over the entire measured window. */
    public double avgRps() {
        if (buckets.isEmpty()) return 0;
        long span = buckets.lastKey() - buckets.firstKey() + 1;
        return total() / (double) span;
    }
}

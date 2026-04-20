package com.example.sgbench.runner;

import com.example.sgbench.consumer.BenchmarkConsumer;
import com.example.sgbench.consumer.ConsumerStats;
import com.example.sgbench.metrics.LatencyHistogram;
import com.example.sgbench.metrics.ThroughputMeter;

import java.util.LinkedHashMap;
import java.util.Map;

/** Result of running one consumer configuration during a scenario. */
public final class RunResult {
    public final String configLabel;
    public final long durationMs;
    public final long totalProcessed;
    public final long totalFailed;
    public final long totalRejected;
    public final double avgRps;
    public final long peakRps;
    public final Map<String, Long> perInstance;
    public final Map<Integer, Long> perPartition;
    public final long procP50us, procP95us, procP99us;
    public final long e2eP50us, e2eP95us, e2eP99us, e2eMaxUs;
    public final ThroughputMeter tputMeter;

    public RunResult(String label, long durationMs, BenchmarkConsumer c) {
        this.configLabel = label;
        this.durationMs = durationMs;
        ConsumerStats s = c.stats();
        this.totalProcessed = s.totalProcessed();
        this.totalFailed = s.totalFailed();
        this.totalRejected = s.totalRejected();
        this.perInstance = s.perInstanceSnapshot();
        this.perPartition = s.perPartitionSnapshot();
        this.tputMeter = c.throughput();
        this.avgRps = tputMeter.avgRps();
        long peak = 0;
        for (long[] b : tputMeter.timeSeries()) peak = Math.max(peak, b[1]);
        this.peakRps = peak;
        LatencyHistogram p = c.processingLatencyMicros();
        this.procP50us = p.p50(); this.procP95us = p.p95(); this.procP99us = p.p99();
        LatencyHistogram e = c.endToEndLatencyMicros();
        this.e2eP50us = e.p50(); this.e2eP95us = e.p95(); this.e2eP99us = e.p99(); this.e2eMaxUs = e.max();
    }

    public Map<String, Object> asMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("configLabel", configLabel);
        m.put("durationMs", durationMs);
        m.put("totalProcessed", totalProcessed);
        m.put("totalFailed", totalFailed);
        m.put("totalRejected", totalRejected);
        m.put("avgRps", avgRps);
        m.put("peakRps", peakRps);
        m.put("perInstance", perInstance);
        m.put("perPartition", perPartition);
        Map<String, Object> proc = new LinkedHashMap<>();
        proc.put("p50us", procP50us); proc.put("p95us", procP95us); proc.put("p99us", procP99us);
        m.put("processingLatencyMicros", proc);
        Map<String, Object> e2e = new LinkedHashMap<>();
        e2e.put("p50us", e2eP50us); e2e.put("p95us", e2eP95us); e2e.put("p99us", e2eP99us); e2e.put("maxUs", e2eMaxUs);
        m.put("endToEndLatencyMicros", e2e);
        return m;
    }
}

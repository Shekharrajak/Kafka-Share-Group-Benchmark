package com.example.sgbench.consumer;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/** Per-consumer-instance and aggregate stats. */
public final class ConsumerStats {
    private final AtomicLong totalProcessed = new AtomicLong();
    private final AtomicLong totalFailed = new AtomicLong();
    private final AtomicLong totalRejected = new AtomicLong();
    private final Map<String, AtomicLong> perInstance = new ConcurrentHashMap<>();
    private final Map<Integer, AtomicLong> perPartition = new ConcurrentHashMap<>();

    public void recordProcessed(String instanceId, int partition) {
        totalProcessed.incrementAndGet();
        perInstance.computeIfAbsent(instanceId, k -> new AtomicLong()).incrementAndGet();
        perPartition.computeIfAbsent(partition, k -> new AtomicLong()).incrementAndGet();
    }
    public void recordFailed() { totalFailed.incrementAndGet(); }
    public void recordRejected() { totalRejected.incrementAndGet(); }

    public long totalProcessed() { return totalProcessed.get(); }
    public long totalFailed() { return totalFailed.get(); }
    public long totalRejected() { return totalRejected.get(); }
    public Map<String, Long> perInstanceSnapshot() {
        Map<String, Long> snap = new java.util.TreeMap<>();
        perInstance.forEach((k,v) -> snap.put(k, v.get()));
        return snap;
    }
    public Map<Integer, Long> perPartitionSnapshot() {
        Map<Integer, Long> snap = new java.util.TreeMap<>();
        perPartition.forEach((k,v) -> snap.put(k, v.get()));
        return snap;
    }
}

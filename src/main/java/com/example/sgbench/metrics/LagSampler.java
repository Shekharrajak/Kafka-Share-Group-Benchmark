package com.example.sgbench.metrics;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

/**
 * Periodically samples consumer-group lag (Kafka log-end-offset minus current offset)
 * for traditional consumer groups. For share groups, lag is not directly observable via
 * the standard AdminClient APIs in 4.x; we fall back to log-end-offset growth.
 */
public final class LagSampler implements AutoCloseable {
    private final Admin admin;
    private final String topic;
    private final String groupId;
    private final ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "lag-sampler"); t.setDaemon(true); return t;
    });
    private final List<long[]> samples = Collections.synchronizedList(new ArrayList<>());
    private final long startMs = System.currentTimeMillis();

    public LagSampler(Admin admin, String topic, String groupId) {
        this.admin = admin;
        this.topic = topic;
        this.groupId = groupId;
    }

    public void start(Duration period) {
        exec.scheduleAtFixedRate(this::sample, 0, period.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void sample() {
        try {
            // Discover partitions
            var topicDesc = admin.describeTopics(Set.of(topic)).allTopicNames().get(5, TimeUnit.SECONDS).get(topic);
            Set<TopicPartition> tps = new HashSet<>();
            Map<TopicPartition, OffsetSpec> latestSpec = new HashMap<>();
            for (var p : topicDesc.partitions()) {
                TopicPartition tp = new TopicPartition(topic, p.partition());
                tps.add(tp);
                latestSpec.put(tp, OffsetSpec.latest());
            }
            var endOffsets = admin.listOffsets(latestSpec).all().get(5, TimeUnit.SECONDS);
            long endTotal = endOffsets.values().stream().mapToLong(o -> o.offset()).sum();

            long committedTotal = 0;
            if (groupId != null) {
                try {
                    Map<String, ListConsumerGroupOffsetsSpec> spec =
                        Map.of(groupId, new ListConsumerGroupOffsetsSpec().topicPartitions(tps));
                    var committed = admin.listConsumerGroupOffsets(spec).partitionsToOffsetAndMetadata(groupId)
                        .get(5, TimeUnit.SECONDS);
                    for (var v : committed.values()) {
                        if (v != null) committedTotal += v.offset();
                    }
                } catch (Exception ignored) {
                    // share group may not expose offsets via this API; lag stays as endTotal
                }
            }
            long elapsedMs = System.currentTimeMillis() - startMs;
            samples.add(new long[]{elapsedMs, endTotal, committedTotal, Math.max(0, endTotal - committedTotal)});
        } catch (Exception ignored) {
            // sampling is best-effort
        }
    }

    public List<long[]> samples() {
        synchronized (samples) { return new ArrayList<>(samples); }
    }

    @Override public void close() {
        exec.shutdownNow();
    }
}

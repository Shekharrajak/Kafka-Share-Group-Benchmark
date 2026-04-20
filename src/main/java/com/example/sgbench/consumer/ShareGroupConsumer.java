package com.example.sgbench.consumer;

import com.example.sgbench.metrics.LatencyHistogram;
import com.example.sgbench.metrics.ThroughputMeter;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/** Pool of KafkaShareConsumer instances all in the same share group. */
public final class ShareGroupConsumer implements BenchmarkConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(ShareGroupConsumer.class);

    private final String bootstrap;
    private final String topic;
    private final String shareGroupId;
    private final WorkSimulator work;
    private final AckMode ackMode;
    private final int batchAckSize;

    private final CopyOnWriteArrayList<Worker> workers = new CopyOnWriteArrayList<>();
    private final ConsumerStats stats = new ConsumerStats();
    private final LatencyHistogram procLatency = new LatencyHistogram("share-process-us");
    private final LatencyHistogram e2eLatency = new LatencyHistogram("share-e2e-us");
    private final ThroughputMeter tput = new ThroughputMeter();
    private final AtomicInteger workerSeq = new AtomicInteger();

    public ShareGroupConsumer(String bootstrap, String topic, String shareGroupId,
                              WorkSimulator work, AckMode ackMode, int batchAckSize) {
        this.bootstrap = bootstrap;
        this.topic = topic;
        this.shareGroupId = shareGroupId;
        this.work = work;
        this.ackMode = ackMode;
        this.batchAckSize = batchAckSize;
    }

    @Override public void start(int instanceCount) {
        for (int i = 0; i < instanceCount; i++) addWorker();
    }
    private void addWorker() {
        int id = workerSeq.incrementAndGet();
        Worker w = new Worker("share-" + id);
        workers.add(w);
        Thread t = new Thread(w, w.id);
        t.setDaemon(true);
        t.start();
    }
    @Override public void scaleTo(int n) {
        int delta = n - workers.size();
        if (delta > 0) for (int i = 0; i < delta; i++) addWorker();
        else if (delta < 0) for (int i = 0; i < -delta; i++) workers.remove(workers.size() - 1).stop();
    }
    @Override public void stop() {
        for (Worker w : workers) w.stop();
        for (Worker w : workers) {
            try { w.thread.join(10_000); } catch (InterruptedException ignored) {}
        }
    }

    @Override public String label() {
        return "ShareGroup[group=" + shareGroupId + ", ack=" + ackMode
                + (ackMode == AckMode.EXPLICIT_BATCH ? ", batch=" + batchAckSize : "") + "]";
    }
    @Override public ConsumerStats stats() { return stats; }
    @Override public LatencyHistogram processingLatencyMicros() { return procLatency; }
    @Override public LatencyHistogram endToEndLatencyMicros() { return e2eLatency; }
    @Override public ThroughputMeter throughput() { return tput; }

    private final class Worker implements Runnable {
        final String id;
        volatile boolean running = true;
        volatile Thread thread;
        Worker(String id) { this.id = id; }
        void stop() { running = false; }

        @Override public void run() {
            thread = Thread.currentThread();
            Properties p = new Properties();
            p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            p.put(ConsumerConfig.GROUP_ID_CONFIG, shareGroupId);
            p.put(ConsumerConfig.CLIENT_ID_CONFIG, id);
            p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            p.put("share.auto.offset.reset", "earliest");
            p.put("share.acknowledgement.mode", ackMode == AckMode.IMPLICIT ? "implicit" : "explicit");
            p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "5000");
            p.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, "65536");

            try (KafkaShareConsumer<String, byte[]> consumer = new KafkaShareConsumer<>(p)) {
                consumer.subscribe(java.util.List.of(topic));
                int sinceAck = 0;
                while (running) {
                    ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(200));
                    if (records.isEmpty()) continue;
                    for (ConsumerRecord<String, byte[]> rec : records) {
                        long start = System.nanoTime();
                        AcknowledgeType ackType;
                        try {
                            work.process();
                            long now = System.nanoTime();
                            procLatency.record((now - start) / 1000L);
                            long produced = PayloadHeaders.readProducedAt(rec.headers());
                            if (produced > 0) e2eLatency.record((now - produced) / 1000L);
                            stats.recordProcessed(id, rec.partition());
                            tput.increment();
                            ackType = AcknowledgeType.ACCEPT;
                        } catch (RuntimeException e) {
                            stats.recordRejected();
                            ackType = AcknowledgeType.REJECT;
                        }
                        if (ackMode != AckMode.IMPLICIT) {
                            consumer.acknowledge(rec, ackType);
                            sinceAck++;
                        }
                        if (ackMode == AckMode.EXPLICIT_BATCH && sinceAck >= batchAckSize) {
                            try { consumer.commitSync(); } catch (Exception ignored) {}
                            sinceAck = 0;
                        }
                        // IMPLICIT: next poll() auto-ACCEPTs whole batch.
                    }
                    if (ackMode != AckMode.IMPLICIT && sinceAck > 0) {
                        try { consumer.commitSync(); } catch (Exception ignored) {}
                        sinceAck = 0;
                    }
                }
            } catch (Exception e) {
                LOG.warn("{} exiting due to {}", id, e.toString());
            }
        }
    }
}

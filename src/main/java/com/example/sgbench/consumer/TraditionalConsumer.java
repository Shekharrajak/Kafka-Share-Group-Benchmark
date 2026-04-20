package com.example.sgbench.consumer;

import com.example.sgbench.metrics.LatencyHistogram;
import com.example.sgbench.metrics.ThroughputMeter;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/** Pool of traditional KafkaConsumer instances all in the same group. */
public final class TraditionalConsumer implements BenchmarkConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(TraditionalConsumer.class);

    private final String bootstrap;
    private final String topic;
    private final String groupId;
    private final WorkSimulator work;
    private final boolean autoCommit;
    private final int batchCommitSize;

    private final CopyOnWriteArrayList<Worker> workers = new CopyOnWriteArrayList<>();
    private final ConsumerStats stats = new ConsumerStats();
    private final LatencyHistogram procLatency = new LatencyHistogram("trad-process-us");
    private final LatencyHistogram e2eLatency = new LatencyHistogram("trad-e2e-us");
    private final ThroughputMeter tput = new ThroughputMeter();
    private final AtomicInteger workerSeq = new AtomicInteger();

    public TraditionalConsumer(String bootstrap, String topic, String groupId,
                               WorkSimulator work, boolean autoCommit, int batchCommitSize) {
        this.bootstrap = bootstrap;
        this.topic = topic;
        this.groupId = groupId;
        this.work = work;
        this.autoCommit = autoCommit;
        this.batchCommitSize = batchCommitSize;
    }

    @Override public void start(int instanceCount) {
        for (int i = 0; i < instanceCount; i++) addWorker();
    }

    private void addWorker() {
        int id = workerSeq.incrementAndGet();
        Worker w = new Worker("trad-" + id);
        workers.add(w);
        Thread t = new Thread(w, w.id);
        t.setDaemon(true);
        t.start();
    }

    @Override public void scaleTo(int newInstanceCount) {
        int delta = newInstanceCount - workers.size();
        if (delta > 0) {
            for (int i = 0; i < delta; i++) addWorker();
        } else if (delta < 0) {
            for (int i = 0; i < -delta; i++) {
                Worker last = workers.remove(workers.size() - 1);
                last.stop();
            }
        }
    }

    @Override public void stop() {
        for (Worker w : workers) w.stop();
        for (Worker w : workers) {
            try { w.thread.join(10_000); } catch (InterruptedException ignored) {}
        }
    }

    @Override public String label() {
        return "Traditional[group=" + groupId + ", autoCommit=" + autoCommit
                + ", batch=" + batchCommitSize + "]";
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
            p.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
            p.put(ConsumerConfig.CLIENT_ID_CONFIG, id);
            p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(autoCommit));
            p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "5000");
            p.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, "65536");
            p.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "200");

            try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(p)) {
                consumer.subscribe(java.util.List.of(topic));
                int sinceCommit = 0;
                while (running) {
                    ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(200));
                    if (records.isEmpty()) continue;
                    for (ConsumerRecord<String, byte[]> rec : records) {
                        long start = System.nanoTime();
                        try {
                            work.process();
                            long now = System.nanoTime();
                            procLatency.record((now - start) / 1000L);
                            long produced = PayloadHeaders.readProducedAt(rec.headers());
                            if (produced > 0) e2eLatency.record((now - produced) / 1000L);
                            stats.recordProcessed(id, rec.partition());
                            tput.increment();
                        } catch (RuntimeException e) {
                            // poison record: traditional has no native handling -> log+skip
                            stats.recordFailed();
                        }
                        sinceCommit++;
                        if (!autoCommit && sinceCommit >= batchCommitSize) {
                            consumer.commitSync();
                            sinceCommit = 0;
                        }
                    }
                    if (!autoCommit && sinceCommit > 0) {
                        try { consumer.commitSync(); } catch (Exception ignored) {}
                        sinceCommit = 0;
                    }
                }
            } catch (Exception e) {
                LOG.warn("{} exiting due to {}", id, e.toString());
            }
        }
    }
}

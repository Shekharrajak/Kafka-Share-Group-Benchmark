package com.example.sgbench.producer;

import com.example.sgbench.consumer.PayloadHeaders;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Java producer for keyed records with partition skew.
 * The built-in kafka-producer-perf-test.sh cannot generate keyed records, so we use this
 * for skew scenarios. For uniform workloads use the perf-test wrapper script.
 */
public final class SkewedProducer {

    private static final Logger LOG = LoggerFactory.getLogger(SkewedProducer.class);

    /** Skew profile: weights for keys A/B/C. */
    public static class Skew {
        public final int[] weights;
        public Skew(int... weights) { this.weights = weights; }
        public static final Skew UNIFORM = new Skew(1,1,1);
        public static final Skew S_80_15_5 = new Skew(80,15,5);
        public static final Skew S_95_5 = new Skew(95,5);
    }

    public static long produce(String bootstrap, String topic, long numRecords,
                               int recordSize, Skew skew, String keyPrefix) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "1");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "20");
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, "65536");
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        p.put(ProducerConfig.BUFFER_MEMORY_CONFIG, String.valueOf(64L * 1024 * 1024));

        // Build cumulative weights for sampling
        int total = 0;
        int[] cumulative = new int[skew.weights.length];
        for (int i = 0; i < skew.weights.length; i++) {
            total += skew.weights[i];
            cumulative[i] = total;
        }

        byte[] payload = new byte[recordSize];
        ThreadLocalRandom.current().nextBytes(payload);

        long start = System.currentTimeMillis();
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(p)) {
            for (long i = 0; i < numRecords; i++) {
                int r = ThreadLocalRandom.current().nextInt(total);
                int keyIdx = 0;
                while (r >= cumulative[keyIdx]) keyIdx++;
                String key = keyPrefix + keyIdx;
                ProducerRecord<String, byte[]> rec = new ProducerRecord<>(topic, key, payload);
                long now = System.nanoTime();
                rec.headers().add(PayloadHeaders.PRODUCED_AT, PayloadHeaders.longToBytes(now));
                producer.send(rec);
            }
            producer.flush();
        }
        long elapsed = System.currentTimeMillis() - start;
        LOG.info("Produced {} records to {} in {} ms ({} rps)",
                numRecords, topic, elapsed, (numRecords * 1000L) / Math.max(1, elapsed));
        return elapsed;
    }
}

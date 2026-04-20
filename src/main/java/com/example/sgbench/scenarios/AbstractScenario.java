package com.example.sgbench.scenarios;

import com.example.sgbench.consumer.AckMode;
import com.example.sgbench.consumer.BenchmarkConsumer;
import com.example.sgbench.consumer.ShareGroupConsumer;
import com.example.sgbench.consumer.TraditionalConsumer;
import com.example.sgbench.consumer.WorkSimulator;
import com.example.sgbench.runner.RunResult;
import com.example.sgbench.runner.ScenarioRunner;
import com.example.sgbench.runner.TopicAdmin;
import com.example.sgbench.producer.SkewedProducer;
import org.apache.kafka.clients.admin.Admin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.UUID;

/**
 * Common scenario helpers.
 *
 * Important note about share-group offset semantics:
 *   When a share group is first seen by the broker, it is positioned at the high-water-mark
 *   (latest offset) of every partition. There is no client-side `auto.offset.reset` for share
 *   groups in Kafka 4.2; the only way to reset to earliest is via the AdminClient
 *   alterShareGroupOffsets() call AFTER the group exists.
 *
 *   To work around this, share group scenarios MUST start consumers FIRST and then produce
 *   records. Traditional consumer scenarios can preload first (auto.offset.reset=earliest works).
 *
 *   This is a real and important architectural difference between the two consumer types and
 *   is part of what we want to surface in the benchmark output.
 */
public abstract class AbstractScenario implements Scenario {
    protected static final Logger LOG = LoggerFactory.getLogger(AbstractScenario.class);
    protected final String runId = UUID.randomUUID().toString().substring(0, 8);

    protected String topicName(String suffix) {
        return "sgbench-" + name() + "-" + suffix + "-" + runId;
    }

    protected String groupId(String prefix) {
        return prefix + "-" + name() + "-" + runId;
    }

    /** Run traditional consumer: preload, then consume from earliest offset. */
    protected RunResult runTraditionalPreloaded(String bootstrap, String topic, int instances,
                                                 long records, int recordSize, SkewedProducer.Skew skew,
                                                 WorkSimulator work, Duration timeout) {
        recreateTopic(bootstrap, topic, partitionsForTopic());
        SkewedProducer.produce(bootstrap, topic, records, recordSize, skew, "k");
        String gid = groupId("trad");
        try (BenchmarkConsumer c = new TraditionalConsumer(bootstrap, topic, gid, work, false, 1000)) {
            String label = String.format("Traditional[%dx]", instances);
            long ms = ScenarioRunner.runUntilDrained(c, instances, records, timeout);
            return new RunResult(label, ms, c);
        }
    }

    /**
     * Run share-group consumer: start consumers first, then produce records (so they are
     * visible to the share group). Returns when consumers have processed `records` rows or timeout hit.
     */
    protected RunResult runShareGroupProduceAfter(String bootstrap, String topic, int instances,
                                                  long records, int recordSize, SkewedProducer.Skew skew,
                                                  WorkSimulator work, AckMode ack, Duration timeout) {
        recreateTopic(bootstrap, topic, partitionsForTopic());
        String gid = groupId("share-" + ack.name().toLowerCase());
        try (ShareGroupConsumer c = new ShareGroupConsumer(bootstrap, topic, gid, work, ack, 500)) {
            String label = String.format("ShareGroup[%dx, ack=%s]", instances, ack);
            long start = System.currentTimeMillis();
            c.start(instances);
            // Let consumers join and start polling
            try { Thread.sleep(8000); } catch (InterruptedException ignored) {}
            // Now produce
            SkewedProducer.produce(bootstrap, topic, records, recordSize, skew, "k");
            long deadline = System.currentTimeMillis() + timeout.toMillis();
            try {
                while (System.currentTimeMillis() < deadline) {
                    if (c.stats().totalProcessed() >= records) break;
                    Thread.sleep(500);
                }
            } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            c.stop();
            long ms = System.currentTimeMillis() - start;
            return new RunResult(label, ms, c);
        }
    }

    /** Override per scenario to set partition count. */
    protected abstract int partitionsForTopic();

    protected void recreateTopic(String bootstrap, String topic, int partitions) {
        try (Admin a = TopicAdmin.newAdmin(bootstrap)) {
            TopicAdmin.recreateTopic(a, topic, partitions);
        }
    }
}

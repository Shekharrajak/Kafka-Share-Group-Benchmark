package com.example.sgbench.scenarios;

import com.example.sgbench.consumer.AckMode;
import com.example.sgbench.consumer.WorkSimulator;
import com.example.sgbench.producer.SkewedProducer;
import com.example.sgbench.runner.ReportFormatter;
import com.example.sgbench.runner.RunResult;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Scenario 1: Beyond-Partition Parallelism.
 * 3 partitions, IO(20ms) work. Traditional caps at 3 active workers (rest idle);
 * share group with N>3 activates all N workers concurrently.
 *
 * Pre-loaded {@value #TARGET} records, drained until done or {@value #TIMEOUT_MIN}-min timeout.
 */
public final class BeyondPartitionScenario extends AbstractScenario {
    private static final long TARGET = 30_000;
    private static final int PARTITIONS = 3;
    private static final int RECORD_SIZE = 200;
    private static final long TIMEOUT_MIN = 5;
    private static final WorkSimulator WORK = WorkSimulator.io(20);

    @Override public String name() { return "beyond-partition"; }
    @Override protected int partitionsForTopic() { return PARTITIONS; }
    @Override public String description() {
        return "3 partitions, IO(20ms) per record. Tests whether share group can use more "
                + "consumers than partitions to scale throughput. " + TARGET + " records.";
    }

    @Override public List<RunResult> run(String bootstrap, Path outputDir) throws Exception {
        Duration timeout = Duration.ofMinutes(TIMEOUT_MIN);
        List<RunResult> results = new ArrayList<>();
        results.add(runTraditionalPreloaded(bootstrap, topicName("trad-3"), 3,
                TARGET, RECORD_SIZE, SkewedProducer.Skew.UNIFORM, WORK, timeout));
        results.add(runTraditionalPreloaded(bootstrap, topicName("trad-10"), 10,
                TARGET, RECORD_SIZE, SkewedProducer.Skew.UNIFORM, WORK, timeout));
        results.add(runShareGroupProduceAfter(bootstrap, topicName("sg-3"), 3,
                TARGET, RECORD_SIZE, SkewedProducer.Skew.UNIFORM, WORK, AckMode.IMPLICIT, timeout));
        results.add(runShareGroupProduceAfter(bootstrap, topicName("sg-10"), 10,
                TARGET, RECORD_SIZE, SkewedProducer.Skew.UNIFORM, WORK, AckMode.IMPLICIT, timeout));
        ReportFormatter.write(this, results, outputDir);
        return results;
    }
}

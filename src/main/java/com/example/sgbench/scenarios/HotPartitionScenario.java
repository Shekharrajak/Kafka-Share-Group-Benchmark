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

/** Scenario 4: Hot partition (80/15/5 key skew). */
public final class HotPartitionScenario extends AbstractScenario {
    private static final long TARGET = 50_000;
    private static final int PARTITIONS = 3;
    private static final int RECORD_SIZE = 200;
    private static final WorkSimulator WORK = WorkSimulator.cpu(50);
    private static final Duration TIMEOUT = Duration.ofMinutes(5);

    @Override public String name() { return "hot-partition"; }
    @Override protected int partitionsForTopic() { return PARTITIONS; }
    @Override public String description() {
        return "3 partitions, 80/15/5 key skew, CPU(50us) per record. " + TARGET + " records.";
    }

    @Override public List<RunResult> run(String bootstrap, Path outputDir) throws Exception {
        List<RunResult> results = new ArrayList<>();
        results.add(runTraditionalPreloaded(bootstrap, topicName("trad-3"), 3,
                TARGET, RECORD_SIZE, SkewedProducer.Skew.S_80_15_5, WORK, TIMEOUT));
        for (int n : new int[]{3, 5, 10}) {
            results.add(runShareGroupProduceAfter(bootstrap, topicName("sg-" + n), n,
                    TARGET, RECORD_SIZE, SkewedProducer.Skew.S_80_15_5, WORK, AckMode.IMPLICIT, TIMEOUT));
        }
        ReportFormatter.write(this, results, outputDir);
        return results;
    }
}

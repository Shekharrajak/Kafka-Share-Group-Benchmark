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

/** Scenario 2: Background Jobs - mixed-duration tasks (RabbitMQ task queue style). */
public final class BackgroundJobsScenario extends AbstractScenario {
    private static final long TARGET = 10_000;
    private static final int PARTITIONS = 5;
    private static final int RECORD_SIZE = 256;
    private static final WorkSimulator WORK = WorkSimulator.variableIo(20, 200);
    private static final Duration TIMEOUT = Duration.ofMinutes(5);

    @Override public String name() { return "background-jobs"; }
    @Override protected int partitionsForTopic() { return PARTITIONS; }
    @Override public String description() {
        return "5 partitions, VARIABLE_IO(20-200ms) per record. " + TARGET + " records.";
    }

    @Override public List<RunResult> run(String bootstrap, Path outputDir) throws Exception {
        List<RunResult> results = new ArrayList<>();
        results.add(runTraditionalPreloaded(bootstrap, topicName("trad-5"), 5,
                TARGET, RECORD_SIZE, SkewedProducer.Skew.UNIFORM, WORK, TIMEOUT));
        results.add(runTraditionalPreloaded(bootstrap, topicName("trad-20"), 20,
                TARGET, RECORD_SIZE, SkewedProducer.Skew.UNIFORM, WORK, TIMEOUT));
        results.add(runShareGroupProduceAfter(bootstrap, topicName("sg-20-impl"), 20,
                TARGET, RECORD_SIZE, SkewedProducer.Skew.UNIFORM, WORK, AckMode.IMPLICIT, TIMEOUT));
        results.add(runShareGroupProduceAfter(bootstrap, topicName("sg-20-expl"), 20,
                TARGET, RECORD_SIZE, SkewedProducer.Skew.UNIFORM, WORK, AckMode.EXPLICIT_PER_RECORD, TIMEOUT));
        ReportFormatter.write(this, results, outputDir);
        return results;
    }
}

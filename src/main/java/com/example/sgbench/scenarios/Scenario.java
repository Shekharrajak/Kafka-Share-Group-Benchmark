package com.example.sgbench.scenarios;

import com.example.sgbench.runner.RunResult;

import java.nio.file.Path;
import java.util.List;

/** A benchmark scenario produces one or more RunResults plus a verdict string. */
public interface Scenario {
    String name();
    String description();
    /**
     * Run setup, all configurations, teardown. Returns RunResults in execution order.
     */
    List<RunResult> run(String bootstrap, Path outputDir) throws Exception;

    /** Decision text printed at the end of the scenario. */
    default String verdict(List<RunResult> results) {
        return computeVerdict(results);
    }

    /** Default verdict: shareGroup vs traditional throughput ratio. */
    static String computeVerdict(List<RunResult> results) {
        RunResult best = results.stream()
                .max((a, b) -> Long.compare(a.totalProcessed, b.totalProcessed))
                .orElse(null);
        RunResult worst = results.stream()
                .min((a, b) -> Long.compare(a.totalProcessed, b.totalProcessed))
                .orElse(null);
        if (best == null || worst == null || best == worst) return "no comparison";
        double ratio = best.totalProcessed / Math.max(1.0, worst.totalProcessed);
        return String.format("Best=%s (%d records, %.0f rps); Worst=%s (%d records, %.0f rps); ratio=%.2fx",
                best.configLabel, best.totalProcessed, best.avgRps,
                worst.configLabel, worst.totalProcessed, worst.avgRps, ratio);
    }
}

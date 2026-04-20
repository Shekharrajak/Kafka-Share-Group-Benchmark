package com.example.sgbench.runner;

import com.example.sgbench.scenarios.Scenario;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/** Writes scenario results into console.txt, raw.json, timeseries.csv. */
public final class ReportFormatter {
    private static final ObjectMapper JSON = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    public static void write(Scenario scenario, List<RunResult> results, Path outputDir) throws Exception {
        Files.createDirectories(outputDir);

        Path console = outputDir.resolve("console.txt");
        try (PrintWriter pw = new PrintWriter(Files.newBufferedWriter(console))) {
            pw.println("=== Scenario: " + scenario.name() + " ===");
            pw.println(scenario.description());
            pw.println();
            pw.printf("%-50s %12s %12s %10s %10s %10s %10s %12s %12s%n",
                    "Configuration", "duration_ms", "processed", "avg_rps", "peak_rps",
                    "proc_p99_us", "e2e_p99_us", "rejected", "failed");
            for (RunResult r : results) {
                pw.printf("%-50s %12d %12d %10.0f %10d %10d %10d %12d %12d%n",
                        r.configLabel, r.durationMs, r.totalProcessed, r.avgRps, r.peakRps,
                        r.procP99us, r.e2eP99us, r.totalRejected, r.totalFailed);
            }
            pw.println();
            pw.println("Per-instance distribution:");
            for (RunResult r : results) {
                pw.println("  " + r.configLabel);
                r.perInstance.forEach((k, v) -> pw.printf("    %-25s %d%n", k, v));
            }
            pw.println();
            pw.println("Per-partition distribution:");
            for (RunResult r : results) {
                pw.println("  " + r.configLabel);
                r.perPartition.forEach((k, v) -> pw.printf("    partition %d  %d%n", k, v));
            }
            pw.println();
            pw.println("VERDICT: " + scenario.verdict(results));
        }

        // raw.json
        Path json = outputDir.resolve("raw.json");
        try (PrintWriter pw = new PrintWriter(Files.newBufferedWriter(json))) {
            pw.println(JSON.writeValueAsString(java.util.Map.of(
                    "scenario", scenario.name(),
                    "description", scenario.description(),
                    "verdict", scenario.verdict(results),
                    "results", results.stream().map(RunResult::asMap).toList()
            )));
        }

        // timeseries.csv per result
        Path csv = outputDir.resolve("timeseries.csv");
        try (PrintWriter pw = new PrintWriter(Files.newBufferedWriter(csv))) {
            pw.println("config,relative_second,records");
            for (RunResult r : results) {
                for (long[] b : r.tputMeter.timeSeries()) {
                    pw.printf("%s,%d,%d%n", r.configLabel, b[0], b[1]);
                }
            }
        }
    }
}

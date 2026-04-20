package com.example.sgbench;

import com.example.sgbench.scenarios.BackgroundJobsScenario;
import com.example.sgbench.scenarios.BeyondPartitionScenario;
import com.example.sgbench.scenarios.HotPartitionScenario;
import com.example.sgbench.scenarios.Scenario;
import com.example.sgbench.runner.RunResult;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.format.DateTimeFormatter;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

@Command(name = "sgbench", mixinStandardHelpOptions = true, version = "1.0",
        description = "Share group vs traditional Kafka consumer benchmark.",
        subcommands = {App.RunScenario.class, App.RunAll.class})
public class App {

    public static void main(String[] args) {
        int rc = new CommandLine(new App()).execute(args);
        System.exit(rc);
    }

    @Command(name = "scenario", description = "Run one named scenario.")
    static class RunScenario implements Callable<Integer> {
        @Option(names = "--name", required = true,
                description = "beyond-partition | background-jobs | hot-partition")
        String name;
        @Option(names = "--bootstrap", defaultValue = "localhost:9092") String bootstrap;
        @Option(names = "--output", defaultValue = "results") String output;

        @Override public Integer call() throws Exception {
            Scenario s = scenarioByName(name);
            String runId = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
            Path dir = Paths.get(output, runId, name);
            Files.createDirectories(dir);
            System.out.println("Running scenario: " + s.name() + " -> " + dir);
            List<RunResult> results = s.run(bootstrap, dir);
            for (RunResult r : results) {
                System.out.printf("  %-50s processed=%d avg_rps=%.0f peak_rps=%d e2e_p99=%dus%n",
                        r.configLabel, r.totalProcessed, r.avgRps, r.peakRps, r.e2eP99us);
            }
            System.out.println("VERDICT: " + s.verdict(results));
            return 0;
        }
    }

    @Command(name = "all", description = "Run all scenarios.")
    static class RunAll implements Callable<Integer> {
        @Option(names = "--bootstrap", defaultValue = "localhost:9092") String bootstrap;
        @Option(names = "--output", defaultValue = "results") String output;

        @Override public Integer call() throws Exception {
            String runId = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
            Path root = Paths.get(output, runId);
            Files.createDirectories(root);
            Map<String, String> verdicts = new LinkedHashMap<>();
            for (Scenario s : List.of(
                    new BeyondPartitionScenario(),
                    new BackgroundJobsScenario(),
                    new HotPartitionScenario())) {
                Path dir = root.resolve(s.name());
                Files.createDirectories(dir);
                System.out.println("=== " + s.name() + " ===");
                List<RunResult> r = s.run(bootstrap, dir);
                String v = s.verdict(r);
                verdicts.put(s.name(), v);
                System.out.println("VERDICT: " + v);
            }
            // SUMMARY.md
            Path sum = root.resolve("SUMMARY.md");
            try (var pw = Files.newBufferedWriter(sum)) {
                pw.write("# Benchmark Summary " + runId + "\n\n");
                for (var e : verdicts.entrySet()) {
                    pw.write("## " + e.getKey() + "\n\n" + e.getValue() + "\n\n");
                }
            }
            System.out.println("Summary written to " + sum);
            return 0;
        }
    }

    static Scenario scenarioByName(String name) {
        return switch (name) {
            case "beyond-partition" -> new BeyondPartitionScenario();
            case "background-jobs" -> new BackgroundJobsScenario();
            case "hot-partition" -> new HotPartitionScenario();
            default -> throw new IllegalArgumentException("Unknown scenario: " + name);
        };
    }
}

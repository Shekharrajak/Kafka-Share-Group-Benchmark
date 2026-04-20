package com.example.sgbench.runner;

import com.example.sgbench.consumer.BenchmarkConsumer;

import java.time.Duration;

/** Drives a single consumer pool for a fixed duration or until a target count is reached. */
public final class ScenarioRunner {
    private ScenarioRunner() {}

    public static long runForDuration(BenchmarkConsumer consumer, int instanceCount, Duration duration) {
        long start = System.currentTimeMillis();
        consumer.start(instanceCount);
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        consumer.stop();
        return System.currentTimeMillis() - start;
    }

    /** Drains until processed >= target OR timeout. Returns elapsed ms. */
    public static long runUntilDrained(BenchmarkConsumer consumer, int instanceCount,
                                       long target, Duration timeout) {
        long start = System.currentTimeMillis();
        consumer.start(instanceCount);
        long deadline = start + timeout.toMillis();
        try {
            while (System.currentTimeMillis() < deadline) {
                long done = consumer.stats().totalProcessed();
                if (done >= target) break;
                Thread.sleep(500);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        consumer.stop();
        return System.currentTimeMillis() - start;
    }
}

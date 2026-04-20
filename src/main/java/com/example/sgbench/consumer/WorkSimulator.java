package com.example.sgbench.consumer;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Simulates per-record processing cost. Each scenario uses a different work profile to
 * isolate the consumer architecture's effect from the work cost.
 */
public final class WorkSimulator {

    public enum Kind { NO_OP, CPU, IO, VARIABLE_IO, POISON_THEN_CPU }

    private final Kind kind;
    private final long minMicros;
    private final long maxMicros;
    private final double poisonFraction;

    private WorkSimulator(Kind kind, long minMicros, long maxMicros, double poisonFraction) {
        this.kind = kind;
        this.minMicros = minMicros;
        this.maxMicros = maxMicros;
        this.poisonFraction = poisonFraction;
    }

    public static WorkSimulator noop() {
        return new WorkSimulator(Kind.NO_OP, 0, 0, 0);
    }
    public static WorkSimulator cpu(long micros) {
        return new WorkSimulator(Kind.CPU, micros, micros, 0);
    }
    public static WorkSimulator io(long millis) {
        return new WorkSimulator(Kind.IO, millis * 1000L, millis * 1000L, 0);
    }
    public static WorkSimulator variableIo(long minMillis, long maxMillis) {
        return new WorkSimulator(Kind.VARIABLE_IO, minMillis * 1000L, maxMillis * 1000L, 0);
    }
    public static WorkSimulator poisonThenCpu(double fraction, long cpuMicros) {
        return new WorkSimulator(Kind.POISON_THEN_CPU, cpuMicros, cpuMicros, fraction);
    }

    /**
     * Process a single record. Returns true on success, false if record should be REJECTed.
     * Throws RuntimeException for poison records (caller decides how to handle).
     */
    public boolean process() {
        switch (kind) {
            case NO_OP:
                return true;
            case CPU:
                spinCpu(minMicros);
                return true;
            case IO:
                sleep(minMicros);
                return true;
            case VARIABLE_IO: {
                long us = ThreadLocalRandom.current().nextLong(minMicros, maxMicros + 1);
                sleep(us);
                return true;
            }
            case POISON_THEN_CPU:
                if (ThreadLocalRandom.current().nextDouble() < poisonFraction) {
                    throw new RuntimeException("poison record");
                }
                spinCpu(minMicros);
                return true;
            default:
                throw new IllegalStateException("unknown kind " + kind);
        }
    }

    private static void spinCpu(long micros) {
        long deadline = System.nanoTime() + micros * 1000L;
        long acc = 0;
        while (System.nanoTime() < deadline) {
            acc += Long.numberOfTrailingZeros(acc + 1);
        }
        // prevent dead-code elimination
        if (acc == Long.MIN_VALUE) System.out.print("");
    }

    private static void sleep(long micros) {
        try {
            Thread.sleep(micros / 1000L, (int) ((micros % 1000L) * 1000L));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override public String toString() {
        switch (kind) {
            case NO_OP: return "NO_OP";
            case CPU: return "CPU(" + minMicros + "us)";
            case IO: return "IO(" + (minMicros / 1000) + "ms)";
            case VARIABLE_IO: return "VARIABLE_IO(" + (minMicros/1000) + "-" + (maxMicros/1000) + "ms)";
            case POISON_THEN_CPU: return String.format("POISON(%.1f%%)+CPU(%dus)", poisonFraction*100, minMicros);
            default: return kind.name();
        }
    }
}

package com.example.sgbench.consumer;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

import java.nio.ByteBuffer;

/** Helpers for embedding/reading the produce timestamp in record headers. */
public final class PayloadHeaders {
    public static final String PRODUCED_AT = "produced_at_nanos";
    private PayloadHeaders() {}

    public static byte[] longToBytes(long v) {
        return ByteBuffer.allocate(Long.BYTES).putLong(v).array();
    }
    public static long bytesToLong(byte[] b) {
        if (b == null || b.length < Long.BYTES) return 0L;
        return ByteBuffer.wrap(b).getLong();
    }
    public static long readProducedAt(Headers headers) {
        Header h = headers.lastHeader(PRODUCED_AT);
        return h == null ? 0L : bytesToLong(h.value());
    }
}

package com.cache.core.store;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * Immutable wrapper around a byte array key for efficient Map lookups.
 * Precomputes and caches the hash code for high-throughput hashing.
 */
public final class ByteArrayKey implements Comparable<ByteArrayKey> {

    private final byte[] bytes;
    private final int hashCode;

    public ByteArrayKey(byte[] bytes) {
        this.bytes = Objects.requireNonNull(bytes, "bytes cannot be null");
        this.hashCode = Arrays.hashCode(bytes);
    }

    public static ByteArrayKey of(byte[] bytes) {
        return new ByteArrayKey(bytes);
    }

    public static ByteArrayKey of(String key) {
        return new ByteArrayKey(key.getBytes(StandardCharsets.UTF_8));
    }

    public byte[] getBytes() {
        return bytes;
    }

    public String asString() {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof ByteArrayKey that)) return false;
        return Arrays.equals(bytes, that.bytes);
    }

    @Override
    public int hashCode() {
        return hashCode;
    }

    @Override
    public int compareTo(ByteArrayKey o) {
        return Arrays.compare(this.bytes, o.bytes);
    }

    @Override
    public String toString() {
        return asString();
    }
}

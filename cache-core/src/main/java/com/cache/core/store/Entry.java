package com.cache.core.store;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * Immutable cache entry stored in the local engine.
 * Represents both live values and versioned tombstones (deletions).
 *
 * @param key         the raw key bytes
 * @param value       the raw value bytes, or null if deleted (tombstone)
 * @param version     monotonically increasing Hybrid Logical Clock timestamp
 * @param expireAtMs  absolute Unix epoch millisecond expiry timestamp (0 = no expiry)
 * @param tombstone   true if this entry represents a deletion marker
 */
public record Entry(
        byte[] key,
        byte[] value,
        long version,
        long expireAtMs,
        boolean tombstone
) {

    public Entry {
        Objects.requireNonNull(key, "key cannot be null");
        if (tombstone && value != null) {
            throw new IllegalArgumentException("Tombstone entry cannot have non-null value");
        }
    }

    /**
     * Factory for a live key-value entry with optional TTL.
     */
    public static Entry of(byte[] key, byte[] value, long version, long expireAtMs) {
        return new Entry(key, value, version, expireAtMs, false);
    }

    /**
     * Factory for a tombstone (deletion marker).
     */
    public static Entry tombstone(byte[] key, long version) {
        return new Entry(key, null, version, 0L, true);
    }

    /**
     * Checks if this entry has expired against the given Unix epoch timestamp.
     */
    public boolean isExpired(long nowMs) {
        return expireAtMs > 0 && nowMs >= expireAtMs;
    }

    /**
     * Checks if this entry is live (not a tombstone and not expired).
     */
    public boolean isLive(long nowMs) {
        return !tombstone && !isExpired(nowMs);
    }

    public String keyAsString() {
        return new String(key, StandardCharsets.UTF_8);
    }

    public String valueAsString() {
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Entry entry)) return false;
        return version == entry.version &&
                expireAtMs == entry.expireAtMs &&
                tombstone == entry.tombstone &&
                Arrays.equals(key, entry.key) &&
                Arrays.equals(value, entry.value);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(version, expireAtMs, tombstone);
        result = 31 * result + Arrays.hashCode(key);
        result = 31 * result + Arrays.hashCode(value);
        return result;
    }

    @Override
    public String toString() {
        return "Entry{" +
                "key=" + keyAsString() +
                ", version=" + version +
                ", expireAtMs=" + expireAtMs +
                ", tombstone=" + tombstone +
                ", value=" + (value == null ? "null" : "[" + value.length + " bytes]") +
                '}';
    }
}

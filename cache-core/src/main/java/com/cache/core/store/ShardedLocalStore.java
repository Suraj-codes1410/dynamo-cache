package com.cache.core.store;

import com.cache.core.hlc.Clock;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * High-throughput sharded in-memory key-value store.
 *
 * <p>Key architectural properties:
 * 1. Sharded into 64 independent segments to minimize lock contention.
 * 2. Strict Last-Write-Wins (LWW) resolution based on Hybrid Logical Clock versions.
 * 3. Atomic, idempotent apply rule guarantees safety under replication retries and out-of-order streams.
 * 4. Lazy expiration on access + segment-level sampling for active background sweeps.
 */
public class ShardedLocalStore {

    public static final int DEFAULT_SEGMENTS = 64;

    private final int numSegments;
    private final ConcurrentHashMap<ByteArrayKey, Entry>[] segments;
    private final Clock clock;

    @SuppressWarnings("unchecked")
    public ShardedLocalStore(Clock clock, int numSegments) {
        if (numSegments <= 0 || (numSegments & (numSegments - 1)) != 0) {
            throw new IllegalArgumentException("numSegments must be a positive power of 2, was: " + numSegments);
        }
        this.clock = Objects.requireNonNull(clock, "clock cannot be null");
        this.numSegments = numSegments;
        this.segments = new ConcurrentHashMap[numSegments];
        for (int i = 0; i < numSegments; i++) {
            this.segments[i] = new ConcurrentHashMap<>();
        }
    }

    public ShardedLocalStore(Clock clock) {
        this(clock, DEFAULT_SEGMENTS);
    }

    public ShardedLocalStore() {
        this(Clock.SYSTEM, DEFAULT_SEGMENTS);
    }

    private int getSegmentIndex(ByteArrayKey key) {
        return (key.hashCode() & 0x7FFFFFFF) & (numSegments - 1);
    }

    /**
     * Reads an entry for the given key.
     * Returns null if key is missing, deleted (tombstone), or expired.
     * Expired keys are lazily pruned from the store.
     */
    public Entry get(byte[] keyBytes) {
        ByteArrayKey key = ByteArrayKey.of(keyBytes);
        int segmentIndex = getSegmentIndex(key);
        ConcurrentHashMap<ByteArrayKey, Entry> segment = segments[segmentIndex];

        Entry entry = segment.get(key);
        if (entry == null) {
            return null;
        }

        long now = clock.currentTimeMillis();
        if (entry.isExpired(now)) {
            // Lazy eviction: atomically remove only if entry hasn't been updated concurrently
            segment.remove(key, entry);
            return null;
        }

        if (entry.tombstone()) {
            return null;
        }

        return entry;
    }

    /**
     * Retrieves the raw stored entry without filtering out tombstones or expired entries.
     * Useful for replication digest checks and migration streaming.
     */
    public Entry getRaw(byte[] keyBytes) {
        ByteArrayKey key = ByteArrayKey.of(keyBytes);
        int segmentIndex = getSegmentIndex(key);
        return segments[segmentIndex].get(key);
    }

    /**
     * Writes or updates an entry with the given version and optional TTL.
     *
     * @return true if the write was applied (its version was strictly newer than existing)
     */
    public boolean put(byte[] keyBytes, byte[] valueBytes, long version, long expireAtMs) {
        Entry incoming = Entry.of(keyBytes, valueBytes, version, expireAtMs);
        return applyIfNewer(incoming);
    }

    /**
     * Deletes a key by writing a versioned tombstone.
     *
     * @return true if the tombstone was applied (its version was strictly newer)
     */
    public boolean delete(byte[] keyBytes, long version) {
        Entry tombstone = Entry.tombstone(keyBytes, version);
        return applyIfNewer(tombstone);
    }

    /**
     * The Golden Apply Invariant:
     * An incoming entry replaces the stored entry if and only if incoming.version > stored.version.
     *
     * This operation is strictly atomic, idempotent, and commutative.
     *
     * @param incoming the incoming entry (live update or tombstone)
     * @return true if the incoming entry was accepted and stored, false if rejected as stale
     */
    public boolean applyIfNewer(Entry incoming) {
        ByteArrayKey key = ByteArrayKey.of(incoming.key());
        int segmentIndex = getSegmentIndex(key);
        ConcurrentHashMap<ByteArrayKey, Entry> segment = segments[segmentIndex];

        AtomicBoolean applied = new AtomicBoolean(false);

        segment.compute(key, (k, existing) -> {
            if (existing == null) {
                applied.set(true);
                return incoming;
            }

            if (incoming.version() > existing.version()) {
                applied.set(true);
                return incoming;
            }

            // Tie-break: if versions are identical, compare tombstones (tombstone wins) or treat as idempotent duplicate
            if (incoming.version() == existing.version()) {
                if (incoming.tombstone() && !existing.tombstone()) {
                    applied.set(true);
                    return incoming;
                }
            }

            // Stale or duplicate write: keep existing
            applied.set(false);
            return existing;
        });

        return applied.get();
    }

    /**
     * Returns the number of segments in this store.
     */
    public int getSegmentCount() {
        return numSegments;
    }

    /**
     * Samples up to sampleSize random entries from the specified segment.
     * Used by the active TTL sweeper and range streamer.
     */
    public List<Entry> sampleSegment(int segmentIndex, int sampleSize) {
        if (segmentIndex < 0 || segmentIndex >= numSegments) {
            throw new IndexOutOfBoundsException("Invalid segment: " + segmentIndex);
        }
        ConcurrentHashMap<ByteArrayKey, Entry> segment = segments[segmentIndex];
        if (segment.isEmpty()) {
            return Collections.emptyList();
        }

        List<Entry> sampled = new ArrayList<>(sampleSize);
        Iterator<Entry> it = segment.values().iterator();
        while (it.hasNext() && sampled.size() < sampleSize) {
            sampled.add(it.next());
        }
        return sampled;
    }

    /**
     * Performs an active TTL sweep on a specific segment.
     * Samples keys, prunes expired ones, and returns the number of expired keys purged.
     */
    public int sweepSegment(int segmentIndex, int sampleSize, long nowMs) {
        ConcurrentHashMap<ByteArrayKey, Entry> segment = segments[segmentIndex];
        if (segment.isEmpty()) {
            return 0;
        }

        int expiredCount = 0;
        int checkedCount = 0;

        for (Map.Entry<ByteArrayKey, Entry> mapEntry : segment.entrySet()) {
            if (checkedCount++ >= sampleSize) {
                break;
            }
            Entry entry = mapEntry.getValue();
            if (entry.isExpired(nowMs)) {
                if (segment.remove(mapEntry.getKey(), entry)) {
                    expiredCount++;
                }
            }
        }

        return expiredCount;
    }

    /**
     * Returns total active live keys count (excluding tombstones and expired keys).
     */
    public long size() {
        long now = clock.currentTimeMillis();
        long count = 0;
        for (ConcurrentHashMap<ByteArrayKey, Entry> segment : segments) {
            for (Entry entry : segment.values()) {
                if (entry.isLive(now)) {
                    count++;
                }
            }
        }
        return count;
    }

    /**
     * Returns total raw entries stored (including tombstones).
     */
    public long rawSize() {
        long count = 0;
        for (ConcurrentHashMap<ByteArrayKey, Entry> segment : segments) {
            count += segment.size();
        }
        return count;
    }

    /**
     * Clears all stored entries across all segments.
     */
    public void clear() {
        for (ConcurrentHashMap<ByteArrayKey, Entry> segment : segments) {
            segment.clear();
        }
    }
}

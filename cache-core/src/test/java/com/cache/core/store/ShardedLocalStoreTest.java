package com.cache.core.store;

import com.cache.core.hlc.FakeClock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

class ShardedLocalStoreTest {

    private FakeClock fakeClock;
    private ShardedLocalStore store;

    @BeforeEach
    void setUp() {
        fakeClock = new FakeClock(1_000_000L);
        store = new ShardedLocalStore(fakeClock, 16);
    }

    private byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Basic put and get returns live value")
    void basicPutAndGet() {
        boolean applied = store.put(bytes("user:1"), bytes("alice"), 100L, 0L);
        assertThat(applied).isTrue();

        Entry entry = store.get(bytes("user:1"));
        assertThat(entry).isNotNull();
        assertThat(entry.valueAsString()).isEqualTo("alice");
        assertThat(entry.version()).isEqualTo(100L);
        assertThat(store.size()).isEqualTo(1L);
    }

    @Test
    @DisplayName("Last-Write-Wins (LWW): Newer version wins, older version is discarded")
    void lastWriteWinsOrdering() {
        store.put(bytes("key1"), bytes("v100"), 100L, 0L);

        // Attempt stale write with version 80
        boolean staleApplied = store.put(bytes("key1"), bytes("v80"), 80L, 0L);
        assertThat(staleApplied).isFalse();
        assertThat(store.get(bytes("key1")).valueAsString()).isEqualTo("v100");

        // Apply newer write with version 150
        boolean newerApplied = store.put(bytes("key1"), bytes("v150"), 150L, 0L);
        assertThat(newerApplied).isTrue();
        assertThat(store.get(bytes("key1")).valueAsString()).isEqualTo("v150");
    }

    @Test
    @DisplayName("Tombstone deletion prevents stale write resurrection")
    void tombstoneDeleteAndResurrectionProtection() {
        store.put(bytes("key1"), bytes("val"), 50L, 0L);

        // Delete at version 100
        boolean deleted = store.delete(bytes("key1"), 100L);
        assertThat(deleted).isTrue();
        assertThat(store.get(bytes("key1"))).isNull();

        // Stale replication write at version 75 arrives: must be rejected by tombstone
        boolean staleRevive = store.put(bytes("key1"), bytes("zombie"), 75L, 0L);
        assertThat(staleRevive).isFalse();
        assertThat(store.get(bytes("key1"))).isNull();

        // Legitimate newer write at version 120 succeeds
        boolean legitimateWrite = store.put(bytes("key1"), bytes("fresh"), 120L, 0L);
        assertThat(legitimateWrite).isTrue();
        assertThat(store.get(bytes("key1")).valueAsString()).isEqualTo("fresh");
    }

    @Test
    @DisplayName("Lazy TTL: Expired key returns null and is pruned from store")
    void lazyTtlEviction() {
        long expireAt = fakeClock.currentTimeMillis() + 500L; // Expires at 1_000_500
        store.put(bytes("session"), bytes("tok"), 10L, expireAt);

        // 400ms later: still active
        fakeClock.advance(400L);
        assertThat(store.get(bytes("session"))).isNotNull();

        // 101ms later: expired
        fakeClock.advance(101L);
        assertThat(store.get(bytes("session"))).isNull();

        // Verify lazy eviction purged it from raw store
        assertThat(store.getRaw(bytes("session"))).isNull();
    }

    @Test
    @DisplayName("Concurrent out-of-order writes always converge to the highest version")
    void concurrentOutOfOrderWritesConvergeToMaxVersion() throws InterruptedException {
        int threads = 8;
        int versionsPerThread = 500;
        byte[] key = bytes("hotKey");

        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int t = 0; t < threads; t++) {
                final int threadId = t;
                pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < versionsPerThread; i++) {
                            long version = (long) (i * threads + threadId) + 1;
                            String val = "val_" + version;
                            store.put(key, bytes(val), version, 0L);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }

            start.countDown();
            done.await();
        }

        long expectedMaxVersion = (long) ((versionsPerThread - 1) * threads + (threads - 1)) + 1;
        Entry finalEntry = store.get(key);
        assertThat(finalEntry).isNotNull();
        assertThat(finalEntry.version()).isEqualTo(expectedMaxVersion);
        assertThat(finalEntry.valueAsString()).isEqualTo("val_" + expectedMaxVersion);
    }
}

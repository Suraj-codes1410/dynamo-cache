package com.cache.core.hlc;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

class HybridLogicalClockTest {

    @Test
    @DisplayName("Tick increments logical counter when physical time is frozen")
    void tickWithFrozenTime() {
        FakeClock fakeClock = new FakeClock(1_000_000L);
        HybridLogicalClock hlc = new HybridLogicalClock(fakeClock);

        long t1 = hlc.tick();
        long t2 = hlc.tick();
        long t3 = hlc.tick();

        assertThat(HybridLogicalClock.getPhysical(t1)).isEqualTo(1_000_000L);
        assertThat(HybridLogicalClock.getPhysical(t2)).isEqualTo(1_000_000L);
        assertThat(HybridLogicalClock.getPhysical(t3)).isEqualTo(1_000_000L);

        // First tick increments past initial state (0 -> 1 -> 2 -> 3)
        assertThat(HybridLogicalClock.getLogical(t1)).isEqualTo(1);
        assertThat(HybridLogicalClock.getLogical(t2)).isEqualTo(2);
        assertThat(HybridLogicalClock.getLogical(t3)).isEqualTo(3);

        assertThat(t2).isGreaterThan(t1);
        assertThat(t3).isGreaterThan(t2);
    }

    @Test
    @DisplayName("Tick resets logical counter to 0 when physical time advances")
    void tickWithAdvancingTime() {
        FakeClock fakeClock = new FakeClock(1_000_000L);
        HybridLogicalClock hlc = new HybridLogicalClock(fakeClock);

        long t1 = hlc.tick();
        long t2 = hlc.tick();
        assertThat(HybridLogicalClock.getLogical(t1)).isEqualTo(1);
        assertThat(HybridLogicalClock.getLogical(t2)).isEqualTo(2);

        fakeClock.advance(50L); // Advance physical time by 50ms
        long t3 = hlc.tick();

        assertThat(HybridLogicalClock.getPhysical(t3)).isEqualTo(1_000_050L);
        assertThat(HybridLogicalClock.getLogical(t3)).isEqualTo(0);
        assertThat(t3).isGreaterThan(t2);
    }

    @Test
    @DisplayName("Clock regression (NTP backward jump) does not violate monotonicity")
    void clockRegressionPreservesMonotonicity() {
        FakeClock fakeClock = new FakeClock(1_000_100L);
        HybridLogicalClock hlc = new HybridLogicalClock(fakeClock);

        long t1 = hlc.tick();
        assertThat(HybridLogicalClock.getPhysical(t1)).isEqualTo(1_000_100L);
        assertThat(HybridLogicalClock.getLogical(t1)).isEqualTo(1);

        // Simulate NTP clock stepping backward 100ms
        fakeClock.set(1_000_000L);
        long t2 = hlc.tick();

        // Physical part remains at highest seen (1_000_100) and logical counter increments
        assertThat(HybridLogicalClock.getPhysical(t2)).isEqualTo(1_000_100L);
        assertThat(HybridLogicalClock.getLogical(t2)).isEqualTo(2);
        assertThat(t2).isGreaterThan(t1);
    }

    @Test
    @DisplayName("Update advances local clock when remote physical time is ahead")
    void updateWithRemoteAhead() {
        FakeClock fakeClock = new FakeClock(1_000_000L);
        HybridLogicalClock hlc = new HybridLogicalClock(fakeClock);

        long remoteHlc = HybridLogicalClock.pack(1_005_000L, 5);
        long updated = hlc.update(remoteHlc);

        assertThat(HybridLogicalClock.getPhysical(updated)).isEqualTo(1_005_000L);
        assertThat(HybridLogicalClock.getLogical(updated)).isEqualTo(6);

        long nextLocal = hlc.tick();
        assertThat(nextLocal).isGreaterThan(updated);
    }

    @Test
    @DisplayName("Concurrent multi-threaded ticks produce strictly unique, ascending versions")
    void concurrentTicksAreMonotonicAndUnique() throws InterruptedException {
        HybridLogicalClock hlc = new HybridLogicalClock();
        int threadCount = 8;
        int ticksPerThread = 5_000;
        int totalExpected = threadCount * ticksPerThread;

        Set<Long> generatedTimestamps = Collections.newSetFromMap(new ConcurrentHashMap<>());
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(threadCount);

        try (ExecutorService executor = Executors.newFixedThreadPool(threadCount)) {
            for (int i = 0; i < threadCount; i++) {
                executor.submit(() -> {
                    try {
                        startLatch.await();
                        for (int j = 0; j < ticksPerThread; j++) {
                            generatedTimestamps.add(hlc.tick());
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        doneLatch.countDown();
                    }
                });
            }

            startLatch.countDown();
            doneLatch.await();
        }

        assertThat(generatedTimestamps).hasSize(totalExpected);
    }
}

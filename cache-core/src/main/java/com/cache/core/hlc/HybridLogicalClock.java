package com.cache.core.hlc;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Hybrid Logical Clock (HLC) combining physical wall-clock time with a logical counter.
 *
 * <p>Format of 64-bit long:
 * - Upper 48 bits: Physical Unix epoch milliseconds (valid for ~8,900 years)
 * - Lower 16 bits: Monotonic logical counter (up to 65,536 events per millisecond per node)
 *
 * <p>Guarantees strictly monotonically increasing timestamps across concurrent local threads
 * and correctly advances when observing remote replica updates, avoiding clock-drift regressions.
 */
public class HybridLogicalClock {

    private static final int LOGICAL_BITS = 16;
    private static final long LOGICAL_MASK = 0xFFFFL;
    private static final long MAX_LOGICAL = LOGICAL_MASK;

    private final Clock clock;
    private final AtomicLong currentHlc;

    public HybridLogicalClock() {
        this(Clock.SYSTEM);
    }

    public HybridLogicalClock(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock cannot be null");
        long initialPhys = clock.currentTimeMillis();
        this.currentHlc = new AtomicLong(pack(initialPhys, 0));
    }

    /**
     * Packs physical epoch milliseconds and logical counter into a single 64-bit long.
     */
    public static long pack(long physicalMs, int logicalCounter) {
        return (physicalMs << LOGICAL_BITS) | (logicalCounter & LOGICAL_MASK);
    }

    /**
     * Extracts physical Unix epoch milliseconds from an HLC version.
     */
    public static long getPhysical(long hlc) {
        return hlc >>> LOGICAL_BITS;
    }

    /**
     * Extracts logical counter from an HLC version.
     */
    public static int getLogical(long hlc) {
        return (int) (hlc & LOGICAL_MASK);
    }

    /**
     * Generates a new monotonically increasing local HLC timestamp.
     */
    public long tick() {
        while (true) {
            long cur = currentHlc.get();
            long curPhys = getPhysical(cur);
            int curLog = getLogical(cur);
            long nowPhys = clock.currentTimeMillis();

            long nextPhys;
            int nextLog;

            if (nowPhys > curPhys) {
                nextPhys = nowPhys;
                nextLog = 0;
            } else {
                nextPhys = curPhys;
                nextLog = curLog + 1;
                if (nextLog > MAX_LOGICAL) {
                    // Counter overflowed in the same millisecond: advance physical part
                    nextPhys = curPhys + 1;
                    nextLog = 0;
                }
            }

            long next = pack(nextPhys, nextLog);
            if (currentHlc.compareAndSet(cur, next)) {
                return next;
            }
        }
    }

    /**
     * Updates the local HLC upon receiving an event with a remote HLC version.
     * Guarantees that subsequent ticks on this node will be strictly greater than
     * both the current local version and the received remote version.
     *
     * @param remoteHlc the HLC version received from a remote message
     * @return the updated local HLC timestamp
     */
    public long update(long remoteHlc) {
        while (true) {
            long cur = currentHlc.get();
            long curPhys = getPhysical(cur);
            int curLog = getLogical(cur);

            long remotePhys = getPhysical(remoteHlc);
            int remoteLog = getLogical(remoteHlc);

            long nowPhys = clock.currentTimeMillis();

            long nextPhys = Math.max(nowPhys, Math.max(curPhys, remotePhys));
            int nextLog;

            if (nextPhys == curPhys && nextPhys == remotePhys) {
                nextLog = Math.max(curLog, remoteLog) + 1;
            } else if (nextPhys == curPhys) {
                nextLog = curLog + 1;
            } else if (nextPhys == remotePhys) {
                nextLog = remoteLog + 1;
            } else {
                // nowPhys was strictly greater than both
                nextLog = 0;
            }

            if (nextLog > MAX_LOGICAL) {
                nextPhys++;
                nextLog = 0;
            }

            long next = pack(nextPhys, nextLog);
            if (currentHlc.compareAndSet(cur, next)) {
                return next;
            }
        }
    }

    /**
     * Returns the latest observed HLC timestamp without advancing it.
     */
    public long now() {
        return currentHlc.get();
    }
}

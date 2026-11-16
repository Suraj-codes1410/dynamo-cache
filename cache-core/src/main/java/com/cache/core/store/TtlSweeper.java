package com.cache.core.store;

import com.cache.core.hlc.Clock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Active background TTL sweeper implementing the Redis probabilistic sampling algorithm.
 *
 * <p>Algorithm per segment:
 * 1. Sample up to {@code sampleSize} (default 20) keys from a segment.
 * 2. Purge all expired keys found.
 * 3. If > {@code repeatThreshold} (default 25%) of the sampled keys were expired, repeat immediately
 *    on that segment (up to {@code maxConsecutiveSweepsPerSegment}).
 * 4. Move to next segment round-robin.
 */
public class TtlSweeper implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(TtlSweeper.class);

    public static final int DEFAULT_SAMPLE_SIZE = 20;
    public static final double DEFAULT_REPEAT_THRESHOLD = 0.25;
    public static final int DEFAULT_MAX_CONSECUTIVE = 10;
    public static final long DEFAULT_INTERVAL_MS = 100L;

    private final ShardedLocalStore store;
    private final Clock clock;
    private final int sampleSize;
    private final double repeatThreshold;
    private final int maxConsecutiveSweeps;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private ScheduledExecutorService scheduler;
    private int nextSegmentIndex = 0;

    public TtlSweeper(ShardedLocalStore store, Clock clock, int sampleSize, double repeatThreshold, int maxConsecutiveSweeps) {
        this.store = Objects.requireNonNull(store, "store cannot be null");
        this.clock = Objects.requireNonNull(clock, "clock cannot be null");
        this.sampleSize = sampleSize;
        this.repeatThreshold = repeatThreshold;
        this.maxConsecutiveSweeps = maxConsecutiveSweeps;
    }

    public TtlSweeper(ShardedLocalStore store, Clock clock) {
        this(store, clock, DEFAULT_SAMPLE_SIZE, DEFAULT_REPEAT_THRESHOLD, DEFAULT_MAX_CONSECUTIVE);
    }

    public TtlSweeper(ShardedLocalStore store) {
        this(store, Clock.SYSTEM);
    }

    /**
     * Starts the background sweeper on a scheduled daemon executor.
     */
    public synchronized void start(long intervalMs) {
        if (running.compareAndSet(false, true)) {
            scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "ttl-sweeper-thread");
                t.setDaemon(true);
                return t;
            });
            scheduler.scheduleWithFixedDelay(this::sweepOnce, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
            log.info("Active TTL sweeper started (interval: {} ms, sampleSize: {})", intervalMs, sampleSize);
        }
    }

    public void start() {
        start(DEFAULT_INTERVAL_MS);
    }

    /**
     * Executes a single sweep cycle across segments.
     * Can be invoked directly in deterministic tests without background threads.
     *
     * @return the total number of expired keys purged in this sweep
     */
    public int sweepOnce() {
        long now = clock.currentTimeMillis();
        int totalPurged = 0;
        int segmentsToSweep = Math.min(16, store.getSegmentCount());

        for (int s = 0; s < segmentsToSweep; s++) {
            int segmentIdx = (nextSegmentIndex++) % store.getSegmentCount();
            int consecutive = 0;

            while (consecutive < maxConsecutiveSweeps) {
                int purged = store.sweepSegment(segmentIdx, sampleSize, now);
                totalPurged += purged;

                double expiredRatio = (double) purged / sampleSize;
                if (expiredRatio > repeatThreshold) {
                    consecutive++;
                } else {
                    break;
                }
            }
        }

        return totalPurged;
    }

    @Override
    public synchronized void close() {
        if (running.compareAndSet(true, false) && scheduler != null) {
            scheduler.shutdownNow();
            log.info("Active TTL sweeper stopped");
        }
    }
}

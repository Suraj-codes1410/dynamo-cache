package com.cache.core.hlc;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Deterministic clock for simulated environments and testing.
 * Allows time to be set or advanced deterministically.
 * FakeClock makes tests deterministic: you control exactly when time changes.
 */
public class FakeClock implements Clock {

    private final AtomicLong currentTimeMs;

    public FakeClock() {
        this(1_700_000_000_000L); // Default base epoch time
    }

    public FakeClock(long initialTimeMs) {
        this.currentTimeMs = new AtomicLong(initialTimeMs);
    }

    @Override
    public long currentTimeMillis() {
        return currentTimeMs.get();
    }

    public void set(long timeMs) {
        currentTimeMs.set(timeMs);
    }

    public long advance(long deltaMs) {
        if (deltaMs < 0) {
            throw new IllegalArgumentException("Cannot advance by negative delta: " + deltaMs);
        }
        return currentTimeMs.addAndGet(deltaMs);
    }
}

package com.cache.core.store;

import com.cache.core.hlc.FakeClock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class TtlExpiryTest {

    private FakeClock fakeClock;
    private ShardedLocalStore store;
    private TtlSweeper sweeper;

    @BeforeEach
    void setUp() {
        fakeClock = new FakeClock(1_000_000L);
        store = new ShardedLocalStore(fakeClock, 16);
        sweeper = new TtlSweeper(store, fakeClock, 20, 0.25, 10);
    }

    private byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Active sweep purges expired keys without requiring read access")
    void activeSweepPurgesExpiredKeys() {
        long expireAt = fakeClock.currentTimeMillis() + 200L;

        // Populate 100 keys expiring in 200ms
        for (int i = 0; i < 100; i++) {
            store.put(bytes("temp:" + i), bytes("val" + i), i + 1, expireAt);
        }

        // Populate 50 persistent keys (no expiry)
        for (int i = 0; i < 50; i++) {
            store.put(bytes("perm:" + i), bytes("val" + i), i + 1000, 0L);
        }

        assertThat(store.size()).isEqualTo(150L);

        // Before expiry: sweep purges 0
        int purgedBefore = sweeper.sweepOnce();
        assertThat(purgedBefore).isEqualTo(0);
        assertThat(store.size()).isEqualTo(150L);

        // Advance time past expiry
        fakeClock.advance(250L);

        // Run sweep cycles until all segments checked
        int totalPurged = 0;
        for (int i = 0; i < 5; i++) {
            totalPurged += sweeper.sweepOnce();
        }

        assertThat(totalPurged).isEqualTo(100);
        assertThat(store.size()).isEqualTo(50L);
        assertThat(store.rawSize()).isEqualTo(50L);

        // Verify permanent keys remain intact
        for (int i = 0; i < 50; i++) {
            assertThat(store.get(bytes("perm:" + i))).isNotNull();
        }
    }
}

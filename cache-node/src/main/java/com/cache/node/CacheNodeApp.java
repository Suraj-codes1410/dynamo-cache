package com.cache.node;

import com.cache.core.hlc.Clock;
import com.cache.core.hlc.HybridLogicalClock;
import com.cache.core.store.ShardedLocalStore;
import com.cache.core.store.TtlSweeper;
import com.cache.net.resp.RespServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point for a standalone cache node (Phase 1 single-node runtime).
 */
public class CacheNodeApp {

    private static final Logger log = LoggerFactory.getLogger(CacheNodeApp.class);
    public static final int DEFAULT_PORT = 6380;

    public static void main(String[] args) {
        int port = parsePort(args);
        log.info("Starting Self-Healing Distributed Cache Node on RESP port {}...", port);

        Clock clock = Clock.SYSTEM;
        HybridLogicalClock hlc = new HybridLogicalClock(clock);
        ShardedLocalStore store = new ShardedLocalStore(clock, 64);

        TtlSweeper ttlSweeper = new TtlSweeper(store, clock);
        ttlSweeper.start();

        RespServer respServer = new RespServer(port, store, hlc, clock);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown hook triggered. Draining and stopping node services...");
            respServer.close();
            ttlSweeper.close();
            log.info("Node shut down cleanly.");
        }, "shutdown-hook"));

        try {
            respServer.start();
            log.info("=================================================================");
            log.info(" Node is ready to accept Redis client connections on port {}", port);
            log.info(" Example: redis-cli -p {} PING", port);
            log.info("=================================================================");
            Thread.currentThread().join(); // Keep running
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.info("Node interrupted, shutting down.");
        }
    }

    private static int parsePort(String[] args) {
        String envPort = System.getenv("CLIENT_PORT");
        if (envPort != null && !envPort.isBlank()) {
            try {
                return Integer.parseInt(envPort.trim());
            } catch (NumberFormatException ignored) {}
        }

        for (String arg : args) {
            if (arg.startsWith("--port=")) {
                try {
                    return Integer.parseInt(arg.substring("--port=".length()).trim());
                } catch (NumberFormatException ignored) {}
            }
        }
        return DEFAULT_PORT;
    }
}

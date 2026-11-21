package com.cache.net.resp;

import com.cache.core.hlc.Clock;
import com.cache.core.hlc.HybridLogicalClock;
import com.cache.core.store.Entry;
import com.cache.core.store.ShardedLocalStore;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Handles incoming client RESP commands, dispatching to local store and HLC.
 */
public class RespCommandHandler extends SimpleChannelInboundHandler<RespFrame> {

    private static final Logger log = LoggerFactory.getLogger(RespCommandHandler.class);

    private final ShardedLocalStore store;
    private final HybridLogicalClock hlc;
    private final Clock clock;

    public RespCommandHandler(ShardedLocalStore store, HybridLogicalClock hlc, Clock clock) {
        this.store = store;
        this.hlc = hlc;
        this.clock = clock;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, RespFrame frame) {
        if (!(frame instanceof RespFrame.Array array) || array.elements() == null || array.elements().isEmpty()) {
            ctx.writeAndFlush(new RespFrame.Error("ERR invalid command format"));
            return;
        }

        List<RespFrame> elements = array.elements();
        String command = extractString(elements.get(0)).toUpperCase();

        try {
            switch (command) {
                case "PING" -> handlePing(ctx, elements);
                case "GET" -> handleGet(ctx, elements);
                case "SET" -> handleSet(ctx, elements);
                case "DEL" -> handleDel(ctx, elements);
                case "EXISTS" -> handleExists(ctx, elements);
                case "TTL" -> handleTtl(ctx, elements, false);
                case "PTTL" -> handleTtl(ctx, elements, true);
                case "EXPIRE" -> handleExpire(ctx, elements);
                case "INFO" -> handleInfo(ctx);
                case "COMMAND" -> ctx.writeAndFlush(RespFrame.Array.EMPTY);
                default -> ctx.writeAndFlush(new RespFrame.Error("ERR unknown command '" + command + "'"));
            }
        } catch (Exception e) {
            log.error("Error executing command {}", command, e);
            ctx.writeAndFlush(new RespFrame.Error("ERR " + e.getMessage()));
        }
    }

    private void handlePing(ChannelHandlerContext ctx, List<RespFrame> elements) {
        if (elements.size() == 1) {
            ctx.writeAndFlush(RespFrame.SimpleString.PONG);
        } else {
            byte[] msg = extractBytes(elements.get(1));
            ctx.writeAndFlush(RespFrame.BulkString.of(msg));
        }
    }

    private void handleGet(ChannelHandlerContext ctx, List<RespFrame> elements) {
        if (elements.size() < 2) {
            ctx.writeAndFlush(new RespFrame.Error("ERR wrong number of arguments for 'get' command"));
            return;
        }
        byte[] key = extractBytes(elements.get(1));
        Entry entry = store.get(key);
        if (entry == null || !entry.isLive(clock.currentTimeMillis())) {
            ctx.writeAndFlush(RespFrame.BulkString.NULL);
        } else {
            ctx.writeAndFlush(RespFrame.BulkString.of(entry.value()));
        }
    }

    private void handleSet(ChannelHandlerContext ctx, List<RespFrame> elements) {
        if (elements.size() < 3) {
            ctx.writeAndFlush(new RespFrame.Error("ERR wrong number of arguments for 'set' command"));
            return;
        }

        byte[] key = extractBytes(elements.get(1));
        byte[] value = extractBytes(elements.get(2));

        long expireAtMs = 0L;
        if (elements.size() >= 5) {
            String opt = extractString(elements.get(3)).toUpperCase();
            long ttlVal;
            try {
                ttlVal = Long.parseLong(extractString(elements.get(4)));
            } catch (NumberFormatException e) {
                ctx.writeAndFlush(new RespFrame.Error("ERR value is not an integer or out of range"));
                return;
            }

            if ("EX".equals(opt)) {
                expireAtMs = clock.currentTimeMillis() + (ttlVal * 1000L);
            } else if ("PX".equals(opt)) {
                expireAtMs = clock.currentTimeMillis() + ttlVal;
            }
        }

        long version = hlc.tick();
        store.put(key, value, version, expireAtMs);
        ctx.writeAndFlush(RespFrame.SimpleString.OK);
    }

    private void handleDel(ChannelHandlerContext ctx, List<RespFrame> elements) {
        if (elements.size() < 2) {
            ctx.writeAndFlush(new RespFrame.Error("ERR wrong number of arguments for 'del' command"));
            return;
        }

        long count = 0;
        for (int i = 1; i < elements.size(); i++) {
            byte[] key = extractBytes(elements.get(i));
            Entry existing = store.get(key);
            if (existing != null && existing.isLive(clock.currentTimeMillis())) {
                long version = hlc.tick();
                if (store.delete(key, version)) {
                    count++;
                }
            }
        }
        ctx.writeAndFlush(new RespFrame.IntegerNumber(count));
    }

    private void handleExists(ChannelHandlerContext ctx, List<RespFrame> elements) {
        if (elements.size() < 2) {
            ctx.writeAndFlush(new RespFrame.Error("ERR wrong number of arguments for 'exists' command"));
            return;
        }

        long count = 0;
        long now = clock.currentTimeMillis();
        for (int i = 1; i < elements.size(); i++) {
            byte[] key = extractBytes(elements.get(i));
            Entry entry = store.get(key);
            if (entry != null && entry.isLive(now)) {
                count++;
            }
        }
        ctx.writeAndFlush(new RespFrame.IntegerNumber(count));
    }

    private void handleTtl(ChannelHandlerContext ctx, List<RespFrame> elements, boolean inMilliseconds) {
        if (elements.size() < 2) {
            ctx.writeAndFlush(new RespFrame.Error("ERR wrong number of arguments for 'ttl' command"));
            return;
        }

        byte[] key = extractBytes(elements.get(1));
        Entry entry = store.get(key);
        long now = clock.currentTimeMillis();

        if (entry == null || !entry.isLive(now)) {
            ctx.writeAndFlush(new RespFrame.IntegerNumber(-2)); // Key does not exist
            return;
        }

        if (entry.expireAtMs() == 0L) {
            ctx.writeAndFlush(new RespFrame.IntegerNumber(-1)); // Key exists with no expiry
            return;
        }

        long remainingMs = Math.max(0, entry.expireAtMs() - now);
        long result = inMilliseconds ? remainingMs : remainingMs / 1000L;
        ctx.writeAndFlush(new RespFrame.IntegerNumber(result));
    }

    private void handleExpire(ChannelHandlerContext ctx, List<RespFrame> elements) {
        if (elements.size() < 3) {
            ctx.writeAndFlush(new RespFrame.Error("ERR wrong number of arguments for 'expire' command"));
            return;
        }

        byte[] key = extractBytes(elements.get(1));
        long seconds;
        try {
            seconds = Long.parseLong(extractString(elements.get(2)));
        } catch (NumberFormatException e) {
            ctx.writeAndFlush(new RespFrame.Error("ERR value is not an integer or out of range"));
            return;
        }

        Entry existing = store.get(key);
        if (existing == null || !existing.isLive(clock.currentTimeMillis())) {
            ctx.writeAndFlush(RespFrame.IntegerNumber.ZERO);
            return;
        }

        long expireAtMs = clock.currentTimeMillis() + (seconds * 1000L);
        long version = hlc.tick();
        store.put(key, existing.value(), version, expireAtMs);
        ctx.writeAndFlush(RespFrame.IntegerNumber.ONE);
    }

    private void handleInfo(ChannelHandlerContext ctx) {
        String info = "# Server\r\n" +
                "role:single-node\r\n" +
                "keys_stored:" + store.size() + "\r\n" +
                "raw_entries:" + store.rawSize() + "\r\n";
        ctx.writeAndFlush(RespFrame.BulkString.of(info));
    }

    private static String extractString(RespFrame frame) {
        if (frame instanceof RespFrame.BulkString b) {
            return b.asString();
        }
        if (frame instanceof RespFrame.SimpleString s) {
            return s.content();
        }
        return "";
    }

    private static byte[] extractBytes(RespFrame frame) {
        if (frame instanceof RespFrame.BulkString b) {
            return b.data();
        }
        if (frame instanceof RespFrame.SimpleString s) {
            return s.content().getBytes(StandardCharsets.UTF_8);
        }
        return new byte[0];
    }
}

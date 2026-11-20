package com.cache.net.resp;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Robust non-blocking RESP v2 protocol decoder.
 * Supports standard multi-bulk arrays (*3\r\n...) as well as inline commands (PING\r\n).
 */
public class RespDecoder extends ByteToMessageDecoder {

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        while (in.isReadable()) {
            in.markReaderIndex();
            RespFrame frame = decodeFrame(in);
            if (frame == null) {
                in.resetReaderIndex();
                return;
            }
            out.add(frame);
        }
    }

    private RespFrame decodeFrame(ByteBuf in) {
        if (!in.isReadable()) {
            return null;
        }

        byte prefix = in.readByte();
        switch (prefix) {
            case '+' -> {
                String line = readLine(in);
                return line == null ? null : new RespFrame.SimpleString(line);
            }
            case '-' -> {
                String line = readLine(in);
                return line == null ? null : new RespFrame.Error(line);
            }
            case ':' -> {
                String line = readLine(in);
                if (line == null) return null;
                try {
                    return new RespFrame.IntegerNumber(Long.parseLong(line));
                } catch (NumberFormatException e) {
                    return new RespFrame.Error("ERR value is not an integer or out of range");
                }
            }
            case '$' -> {
                String line = readLine(in);
                if (line == null) return null;
                int length;
                try {
                    length = Integer.parseInt(line);
                } catch (NumberFormatException e) {
                    return new RespFrame.Error("ERR bulk length must be an integer");
                }

                if (length == -1) {
                    return RespFrame.BulkString.NULL;
                }
                if (in.readableBytes() < length + 2) {
                    return null; // Not enough bytes yet
                }

                byte[] data = new byte[length];
                in.readBytes(data);
                in.skipBytes(2); // Skip trailing \r\n
                return new RespFrame.BulkString(data);
            }
            case '*' -> {
                String line = readLine(in);
                if (line == null) return null;
                int count;
                try {
                    count = Integer.parseInt(line);
                } catch (NumberFormatException e) {
                    return new RespFrame.Error("ERR array count must be an integer");
                }

                if (count == -1) {
                    return RespFrame.Array.NULL;
                }

                List<RespFrame> elements = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    RespFrame element = decodeFrame(in);
                    if (element == null) {
                        return null; // Partial array: wait for more bytes
                    }
                    elements.add(element);
                }
                return new RespFrame.Array(elements);
            }
            default -> {
                // Inline command (e.g. PING\r\n or GET key\r\n)
                in.readerIndex(in.readerIndex() - 1); // Rewind the prefix byte
                String line = readLine(in);
                if (line == null) {
                    return null;
                }
                String[] parts = line.trim().split("\\s+");
                List<RespFrame> elements = new ArrayList<>(parts.length);
                for (String part : parts) {
                    if (!part.isEmpty()) {
                        elements.add(RespFrame.BulkString.of(part));
                    }
                }
                return new RespFrame.Array(elements);
            }
        }
    }

    private String readLine(ByteBuf in) {
        int eol = findEndOfLine(in);
        if (eol < 0) {
            return null;
        }

        int length = eol - in.readerIndex();
        byte[] lineBytes = new byte[length];
        in.readBytes(lineBytes);
        in.skipBytes(2); // Skip CRLF (\r\n)
        return new String(lineBytes, StandardCharsets.UTF_8);
    }

    private int findEndOfLine(ByteBuf in) {
        int readerIndex = in.readerIndex();
        int writerIndex = in.writerIndex();
        for (int i = readerIndex; i < writerIndex - 1; i++) {
            if (in.getByte(i) == '\r' && in.getByte(i + 1) == '\n') {
                return i;
            }
        }
        return -1;
    }
}

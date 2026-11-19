package com.cache.net.resp;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

import java.nio.charset.StandardCharsets;

/**
 * Encodes RespFrame objects into RESP v2 wire format.
 */
public class RespEncoder extends MessageToByteEncoder<RespFrame> {

    private static final byte[] CRLF = new byte[]{'\r', '\n'};
    private static final byte[] NULL_BULK_STRING = new byte[]{'$', '-', '1', '\r', '\n'};
    private static final byte[] NULL_ARRAY = new byte[]{'*', '-', '1', '\r', '\n'};

    @Override
    protected void encode(ChannelHandlerContext ctx, RespFrame msg, ByteBuf out) {
        writeFrame(msg, out);
    }

    public static void writeFrame(RespFrame frame, ByteBuf out) {
        switch (frame) {
            case RespFrame.SimpleString s -> {
                out.writeByte('+');
                out.writeBytes(s.content().getBytes(StandardCharsets.UTF_8));
                out.writeBytes(CRLF);
            }
            case RespFrame.Error err -> {
                out.writeByte('-');
                out.writeBytes(err.message().getBytes(StandardCharsets.UTF_8));
                out.writeBytes(CRLF);
            }
            case RespFrame.IntegerNumber num -> {
                out.writeByte(':');
                out.writeBytes(Long.toString(num.value()).getBytes(StandardCharsets.US_ASCII));
                out.writeBytes(CRLF);
            }
            case RespFrame.BulkString bulk -> {
                if (bulk.isNull()) {
                    out.writeBytes(NULL_BULK_STRING);
                } else {
                    out.writeByte('$');
                    byte[] data = bulk.data();
                    out.writeBytes(Integer.toString(data.length).getBytes(StandardCharsets.US_ASCII));
                    out.writeBytes(CRLF);
                    out.writeBytes(data);
                    out.writeBytes(CRLF);
                }
            }
            case RespFrame.Array arr -> {
                if (arr.isNull()) {
                    out.writeBytes(NULL_ARRAY);
                } else {
                    out.writeByte('*');
                    out.writeBytes(Integer.toString(arr.elements().size()).getBytes(StandardCharsets.US_ASCII));
                    out.writeBytes(CRLF);
                    for (RespFrame element : arr.elements()) {
                        writeFrame(element, out);
                    }
                }
            }
        }
    }
}

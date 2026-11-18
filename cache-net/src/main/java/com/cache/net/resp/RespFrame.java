package com.cache.net.resp;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Algebraic data type representing Redis Serialization Protocol (RESP v2) frames.
 */
public sealed interface RespFrame {

    record SimpleString(String content) implements RespFrame {
        public static final SimpleString OK = new SimpleString("OK");
        public static final SimpleString PONG = new SimpleString("PONG");

        public SimpleString {
            Objects.requireNonNull(content, "content cannot be null");
        }
    }

    record Error(String message) implements RespFrame {
        public static final Error UNAVAILABLE = new Error("UNAVAILABLE Not enough replicas reachable");

        public Error {
            Objects.requireNonNull(message, "message cannot be null");
        }
    }

    record IntegerNumber(long value) implements RespFrame {
        public static final IntegerNumber ZERO = new IntegerNumber(0);
        public static final IntegerNumber ONE = new IntegerNumber(1);
    }

    record BulkString(byte[] data) implements RespFrame {
        public static final BulkString NULL = new BulkString(null);

        public static BulkString of(String text) {
            return new BulkString(text.getBytes(StandardCharsets.UTF_8));
        }

        public static BulkString of(byte[] bytes) {
            return new BulkString(bytes);
        }

        public boolean isNull() {
            return data == null;
        }

        public String asString() {
            return data == null ? null : new String(data, StandardCharsets.UTF_8);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof BulkString that)) return false;
            return Arrays.equals(data, that.data);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(data);
        }
    }

    record Array(List<RespFrame> elements) implements RespFrame {
        public static final Array EMPTY = new Array(Collections.emptyList());
        public static final Array NULL = new Array(null);

        public Array(List<RespFrame> elements) {
            this.elements = elements == null ? null : List.copyOf(elements);
        }

        public boolean isNull() {
            return elements == null;
        }
    }
}

package com.cache.net.resp;

import com.cache.core.hlc.Clock;
import com.cache.core.hlc.HybridLogicalClock;
import com.cache.core.store.ShardedLocalStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class RespServerIntegrationTest {

    private ShardedLocalStore store;
    private HybridLogicalClock hlc;
    private RespServer server;
    private int port;

    @BeforeEach
    void setUp() throws Exception {
        store = new ShardedLocalStore(Clock.SYSTEM, 16);
        hlc = new HybridLogicalClock(Clock.SYSTEM);
        // Bind to port 0 for dynamic free port allocation
        server = new RespServer(0, store, hlc, Clock.SYSTEM);
        server.start();
        port = server.getBoundPort();
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.close();
        }
    }

    private Socket connect() throws Exception {
        return new Socket("127.0.0.1", port);
    }

    @Test
    @DisplayName("Handles standard RESP PING, SET, GET, DEL, EXISTS commands")
    void endToEndRespCommands() throws Exception {
        try (Socket socket = connect();
             OutputStream out = socket.getOutputStream();
             BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {

            // 1. PING
            out.write("*1\r\n$4\r\nPING\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertThat(in.readLine()).isEqualTo("+PONG");

            // 2. SET key value
            out.write("*3\r\n$3\r\nSET\r\n$4\r\nuser\r\n$5\r\nalice\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertThat(in.readLine()).isEqualTo("+OK");

            // 3. GET key
            out.write("*2\r\n$3\r\nGET\r\n$4\r\nuser\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertThat(in.readLine()).isEqualTo("$5");
            assertThat(in.readLine()).isEqualTo("alice");

            // 4. GET non-existent key returns $-1
            out.write("*2\r\n$3\r\nGET\r\n$7\r\nunknown\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertThat(in.readLine()).isEqualTo("$-1");

            // 5. EXISTS user
            out.write("*2\r\n$6\r\nEXISTS\r\n$4\r\nuser\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertThat(in.readLine()).isEqualTo(":1");

            // 6. DEL user
            out.write("*2\r\n$3\r\nDEL\r\n$4\r\nuser\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertThat(in.readLine()).isEqualTo(":1");

            // 7. GET user after DEL returns $-1
            out.write("*2\r\n$3\r\nGET\r\n$4\r\nuser\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertThat(in.readLine()).isEqualTo("$-1");
        }
    }

    @Test
    @DisplayName("Handles inline commands such as PING text")
    void inlineCommands() throws Exception {
        try (Socket socket = connect();
             OutputStream out = socket.getOutputStream();
             BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {

            out.write("PING hello\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertThat(in.readLine()).isEqualTo("$5");
            assertThat(in.readLine()).isEqualTo("hello");
        }
    }

    @Test
    @DisplayName("Handles SET with EX seconds and TTL query")
    void setWithExpiryAndTtl() throws Exception {
        try (Socket socket = connect();
             OutputStream out = socket.getOutputStream();
             BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {

            // SET temp value EX 10
            out.write("*5\r\n$3\r\nSET\r\n$4\r\ntemp\r\n$3\r\nval\r\n$2\r\nEX\r\n$2\r\n10\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertThat(in.readLine()).isEqualTo("+OK");

            // TTL temp
            out.write("*2\r\n$3\r\nTTL\r\n$4\r\ntemp\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            String ttlLine = in.readLine();
            assertThat(ttlLine).startsWith(":");
            long ttl = Long.parseLong(ttlLine.substring(1));
            assertThat(ttl).isBetween(8L, 10L);
        }
    }
}

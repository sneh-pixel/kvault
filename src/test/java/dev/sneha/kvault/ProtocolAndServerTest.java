package dev.sneha.kvault;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ProtocolAndServerTest {

    @TempDir
    Path dir;

    private final FakeClock clock = new FakeClock();
    private KVault store;

    @BeforeEach
    void open() throws IOException {
        store = KVault.open(KVault.Config.defaults(dir).withClock(clock));
    }

    @AfterEach
    void close() throws IOException {
        store.close();
    }

    @Nested
    class ProtocolCommands {

        private Protocol protocol() {
            return new Protocol(store);
        }

        @Test
        void setGetDelete() {
            Protocol p = protocol();
            assertEquals("OK", p.handle("SET greeting hello world"));
            assertEquals("VALUE hello world", p.handle("GET greeting"));
            assertEquals("INT 1", p.handle("DEL greeting"));
            assertEquals("INT 0", p.handle("del greeting"));
            assertEquals("NIL", p.handle("GET greeting"));
        }

        @Test
        void setexAndTtl() {
            Protocol p = protocol();
            assertEquals("OK", p.handle("SETEX otp 30 482913"));
            assertEquals("INT 30", p.handle("TTL otp"));
            clock.advance(29_500);
            assertEquals("INT 1", p.handle("TTL otp"));
            clock.advance(500);
            assertEquals("NIL", p.handle("GET otp"));
            assertEquals("INT -2", p.handle("TTL otp"));
            p.handle("SET forever x");
            assertEquals("INT -1", p.handle("TTL forever"));
        }

        @ParameterizedTest
        @CsvSource(delimiter = '|', value = {
            "''                 | ERR empty command",
            "FLY away           | ERR unknown command 'FLY'",
            "SET onlykey        | ERR usage: SET key value",
            "SETEX k abc v      | ERR seconds must be a whole number",
            "SETEX k 0 v        | ERR seconds must be between 1 and 315360000",
            "SETEX k 5          | ERR usage: SETEX key seconds value",
            "GET a b            | ERR expected exactly one key",
            "GET                | ERR expected exactly one key",
        })
        void rejectsBadInput(String line, String expected) {
            assertEquals(expected, protocol().handle(line));
        }

        @Test
        void statsAndPingAndCompact() {
            Protocol p = protocol();
            assertEquals("PONG", p.handle("ping"));
            p.handle("SET a 1");
            p.handle("GET a");
            p.handle("GET b");
            assertEquals("STATS size=1 hits=1 misses=1 evictions=0 expirations=0 hit_rate=0.500",
                    p.handle("STATS"));
            assertEquals("OK", p.handle("COMPACT"));
        }
    }

    @Nested
    class OverTcp {

        private Server server;

        @BeforeEach
        void start() throws IOException {
            server = Server.start(store, 0);
        }

        @AfterEach
        void stop() throws IOException {
            server.close();
        }

        @Test
        @DisplayName("a real client can set and get over a socket")
        void roundTrip() throws IOException {
            try (KvClient client = new KvClient("127.0.0.1", server.port())) {
                assertEquals("PONG", client.send("PING"));
                assertEquals("OK", client.send("SET name Sneha Singha"));
                assertEquals("VALUE Sneha Singha", client.send("GET name"));
            }
        }

        @Test
        @DisplayName("100 concurrent clients each see their own writes")
        void manyClients() throws Exception {
            int clients = 100;
            try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<Boolean>> results = new ArrayList<>();
                for (int c = 0; c < clients; c++) {
                    int id = c;
                    results.add(pool.submit(() -> {
                        try (KvClient client = new KvClient("127.0.0.1", server.port())) {
                            for (int i = 0; i < 50; i++) {
                                client.send("SET c" + id + ":" + i + " " + i);
                            }
                            return client.send("GET c" + id + ":49").equals("VALUE 49");
                        }
                    }));
                }
                for (Future<Boolean> result : results) {
                    assertTrue(result.get());
                }
            }
            assertEquals(clients * 50, store.stats().size());
        }

        @Test
        @DisplayName("an oversized line gets an error and the connection is closed")
        void rejectsHugeLines() throws IOException {
            try (KvClient client = new KvClient("127.0.0.1", server.port())) {
                String huge = "SET k " + "x".repeat(Server.MAX_LINE_CHARS + 10);
                assertEquals("ERR line too long", client.send(huge));
            }
            try (KvClient client = new KvClient("127.0.0.1", server.port())) {
                assertEquals("PONG", client.send("PING")); // server is still healthy
            }
        }

        @Test
        void handlesCrLfLineEndings() throws IOException {
            try (KvClient client = new KvClient("127.0.0.1", server.port())) {
                assertEquals("OK", client.send("SET k v\r"));
                assertEquals("VALUE v", client.send("GET k"));
            }
        }
    }
}

package dev.sneha.kvault;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class KVaultTest {

    @TempDir
    Path dir;

    private final FakeClock clock = new FakeClock();

    private KVault.Config config() {
        return KVault.Config.defaults(dir).withClock(clock)
                .withFsync(WriteAheadLog.FsyncPolicy.ALWAYS);
    }

    @Test
    @DisplayName("data written before a restart is there after it")
    void survivesRestart() throws IOException {
        try (KVault store = KVault.open(config())) {
            store.put("user:1", "Sneha");
            store.put("user:2", "Asha");
            store.put("user:1", "Sneha S.");
            store.delete("user:2");
        }

        try (KVault store = KVault.open(config())) {
            assertEquals(Optional.of("Sneha S."), store.get("user:1"));
            assertEquals(Optional.empty(), store.get("user:2"));
            assertEquals(4, store.recoveredRecords());
        }
    }

    @Test
    @DisplayName("TTLs are stored as absolute times, so they keep counting while the server is down")
    void ttlSurvivesRestart() throws IOException {
        try (KVault store = KVault.open(config())) {
            store.put("session", "abc", 10_000);
            store.put("stale", "old");
            store.put("stale", "new", 1_000);
        }
        clock.advance(5_000);

        try (KVault store = KVault.open(config())) {
            assertEquals(Optional.of(5_000L), store.ttlMillis("session"));
            // The expired write must not resurrect the older permanent value.
            assertEquals(Optional.empty(), store.get("stale"));
        }
    }

    @Test
    @DisplayName("compaction shrinks the log and keeps exactly the live data")
    void compactionKeepsLiveData() throws IOException {
        try (KVault store = KVault.open(config())) {
            for (int i = 0; i < 500; i++) {
                store.put("counter", Integer.toString(i));
            }
            long before = store.logBytes();
            store.compact();
            assertTrue(store.logBytes() < before / 100);
        }
        try (KVault store = KVault.open(config())) {
            assertEquals(Optional.of("499"), store.get("counter"));
            assertEquals(1, store.recoveredRecords());
        }
    }

    @Test
    @DisplayName("the log compacts itself once it passes the size threshold")
    void autoCompaction() throws IOException {
        try (KVault store = KVault.open(config().withCompactAfterBytes(4_096))) {
            for (int i = 0; i < 2_000; i++) {
                store.put("k" + (i % 10), "value-" + i);
            }
            assertTrue(store.logBytes() < 8_192, "log was " + store.logBytes() + " bytes");
            assertEquals(Optional.of("value-1999"), store.get("k9"));
        }
    }

    @Test
    @DisplayName("concurrent writers on many threads lose nothing")
    void concurrentWrites() throws Exception {
        int threads = 16;
        int perThread = 200;
        try (KVault store = KVault.open(config().withFsync(WriteAheadLog.FsyncPolicy.EVERY_SECOND));
             ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int id = t;
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < perThread; i++) {
                        store.put("t" + id + ":" + i, "v");
                    }
                }));
            }
            for (Future<?> f : futures) {
                f.get();
            }
            assertEquals(threads * perThread, store.stats().size());
        }
        try (KVault store = KVault.open(config())) {
            assertEquals(threads * perThread, store.stats().size());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "has space", "tab\tkey"})
    void rejectsBadKeys(String key) throws IOException {
        try (KVault store = KVault.open(config())) {
            assertThrows(IllegalArgumentException.class, () -> store.put(key, "v"));
        }
    }

    @Test
    void rejectsBadValuesAndTtls() throws IOException {
        try (KVault store = KVault.open(config())) {
            String huge = "x".repeat(KVault.MAX_VALUE_LENGTH + 1);
            assertThrows(IllegalArgumentException.class, () -> store.put("k", huge));
            assertThrows(IllegalArgumentException.class, () -> store.put("k", "v", 0));
            assertThrows(IllegalArgumentException.class,
                    () -> store.get("k".repeat(KVault.MAX_KEY_LENGTH + 1)));
        }
    }
}

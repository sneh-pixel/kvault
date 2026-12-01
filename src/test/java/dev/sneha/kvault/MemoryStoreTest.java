package dev.sneha.kvault;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Optional;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MemoryStoreTest {

    private final FakeClock clock = new FakeClock();

    private static MemoryStore.Entry forever(String value) {
        return new MemoryStore.Entry(value, MemoryStore.Entry.NO_EXPIRY);
    }

    @Test
    @DisplayName("evicts the least recently used key when full")
    void evictsLeastRecentlyUsed() {
        MemoryStore store = new MemoryStore(2, clock);
        store.put("a", forever("1"));
        store.put("b", forever("2"));
        store.get("a"); // a is now more recent than b
        store.put("c", forever("3"));

        assertEquals(Optional.of("1"), store.get("a"));
        assertEquals(Optional.empty(), store.get("b"));
        assertEquals(Optional.of("3"), store.get("c"));
        assertEquals(1, store.stats().evictions());
    }

    @Test
    @DisplayName("expired keys disappear on read without sleeping")
    void expiresLazily() {
        MemoryStore store = new MemoryStore(10, clock);
        store.put("k", new MemoryStore.Entry("v", clock.nowMillis() + 500));
        assertEquals(Optional.of("v"), store.get("k"));

        clock.advance(500);

        assertEquals(Optional.empty(), store.get("k"));
        assertEquals(1, store.stats().expirations());
    }

    @Test
    @DisplayName("sweep removes expired keys nobody reads")
    void sweepRemovesExpired() {
        MemoryStore store = new MemoryStore(10, clock);
        store.put("short", new MemoryStore.Entry("v", clock.nowMillis() + 10));
        store.put("long", forever("v"));
        clock.advance(11);

        assertEquals(1, store.sweepExpired());
        assertEquals(1, store.stats().size());
    }

    @Test
    void ttlReportsRemainingNoExpiryAndMissing() {
        MemoryStore store = new MemoryStore(10, clock);
        store.put("t", new MemoryStore.Entry("v", clock.nowMillis() + 3000));
        store.put("p", forever("v"));

        assertEquals(Optional.of(3000L), store.ttlMillis("t"));
        assertEquals(Optional.of(-1L), store.ttlMillis("p"));
        assertEquals(Optional.empty(), store.ttlMillis("none"));
    }

    @Test
    void deleteReportsWhetherALiveKeyExisted() {
        MemoryStore store = new MemoryStore(10, clock);
        store.put("k", forever("v"));
        assertTrue(store.delete("k"));
        assertFalse(store.delete("k"));
    }

    @Test
    void hitRateCountsHitsAndMisses() {
        MemoryStore store = new MemoryStore(10, clock);
        store.put("k", forever("v"));
        store.get("k");
        store.get("missing");
        assertEquals(0.5, store.stats().hitRate());
        assertEquals(0.0, new Stats(0, 0, 0, 0, 0).hitRate());
    }

    @Test
    void liveEntriesSkipsExpired() {
        MemoryStore store = new MemoryStore(10, clock);
        store.put("dead", new MemoryStore.Entry("v", clock.nowMillis() + 1));
        store.put("alive", forever("v"));
        clock.advance(5);
        assertEquals(1, store.liveEntries().size());
        assertEquals("alive", store.liveEntries().getFirst().getKey());
    }

    @Test
    void rejectsZeroCapacity() {
        assertThrows(IllegalArgumentException.class, () -> new MemoryStore(0, clock));
    }
}

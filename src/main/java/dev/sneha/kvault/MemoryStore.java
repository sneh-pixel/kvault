package dev.sneha.kvault;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Bounded in-memory map with least-recently-used eviction and per-key expiry.
 *
 * <p>LRU order comes from {@link LinkedHashMap} in access-order mode: every get moves the key to
 * the tail, so the head is always the least recently used entry. Because a get also reorders the
 * list, reads mutate internal state, which is why a single lock guards every operation rather than
 * a read-write lock.
 *
 * <p>Expired keys are removed lazily when touched and eagerly by {@link #sweepExpired()}, the same
 * two-pronged approach Redis uses.
 */
public final class MemoryStore {

    /** A stored value and its absolute expiry time (0 means it never expires). */
    public record Entry(String value, long expiresAtMillis) {
        public static final long NO_EXPIRY = 0L;

        boolean isExpired(long now) {
            return expiresAtMillis != NO_EXPIRY && now >= expiresAtMillis;
        }
    }

    private static final float LOAD_FACTOR = 0.75f;
    private static final int INITIAL_CAPACITY = 16;

    private final int maxEntries;
    private final Clock clock;
    private final ReentrantLock lock = new ReentrantLock();
    private final LinkedHashMap<String, Entry> map;
    private long hits;
    private long misses;
    private long evictions;
    private long expirations;

    public MemoryStore(int maxEntries, Clock clock) {
        if (maxEntries < 1) {
            throw new IllegalArgumentException("maxEntries must be at least 1");
        }
        this.maxEntries = maxEntries;
        this.clock = clock;
        this.map = new LinkedHashMap<>(INITIAL_CAPACITY, LOAD_FACTOR, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Entry> eldest) {
                boolean full = size() > MemoryStore.this.maxEntries;
                if (full) {
                    evictions++;
                }
                return full;
            }
        };
    }

    public Optional<String> get(String key) {
        lock.lock();
        try {
            Entry entry = map.get(key);
            if (entry == null) {
                misses++;
                return Optional.empty();
            }
            if (entry.isExpired(clock.nowMillis())) {
                map.remove(key);
                expirations++;
                misses++;
                return Optional.empty();
            }
            hits++;
            return Optional.of(entry.value());
        } finally {
            lock.unlock();
        }
    }

    public void put(String key, Entry entry) {
        lock.lock();
        try {
            map.put(key, entry);
        } finally {
            lock.unlock();
        }
    }

    public boolean delete(String key) {
        lock.lock();
        try {
            Entry removed = map.remove(key);
            return removed != null && !removed.isExpired(clock.nowMillis());
        } finally {
            lock.unlock();
        }
    }

    /** Remaining time to live in ms: -1 if the key has no expiry, empty if the key is absent. */
    public Optional<Long> ttlMillis(String key) {
        lock.lock();
        try {
            Entry entry = map.get(key);
            long now = clock.nowMillis();
            if (entry == null || entry.isExpired(now)) {
                return Optional.empty();
            }
            return Optional.of(entry.expiresAtMillis() == Entry.NO_EXPIRY
                    ? -1L
                    : entry.expiresAtMillis() - now);
        } finally {
            lock.unlock();
        }
    }

    /** Removes every expired entry and returns how many were removed. */
    public int sweepExpired() {
        lock.lock();
        try {
            long now = clock.nowMillis();
            int removed = 0;
            Iterator<Entry> values = map.values().iterator();
            while (values.hasNext()) {
                if (values.next().isExpired(now)) {
                    values.remove();
                    removed++;
                }
            }
            expirations += removed;
            return removed;
        } finally {
            lock.unlock();
        }
    }

    /** Copy of all live entries, oldest access first. Used to write compaction snapshots. */
    public List<Map.Entry<String, Entry>> liveEntries() {
        lock.lock();
        try {
            long now = clock.nowMillis();
            List<Map.Entry<String, Entry>> live = new ArrayList<>(map.size());
            for (Map.Entry<String, Entry> e : map.entrySet()) {
                if (!e.getValue().isExpired(now)) {
                    live.add(Map.entry(e.getKey(), e.getValue()));
                }
            }
            return live;
        } finally {
            lock.unlock();
        }
    }

    public Stats stats() {
        lock.lock();
        try {
            return new Stats(hits, misses, evictions, expirations, map.size());
        } finally {
            lock.unlock();
        }
    }
}

package dev.sneha.kvault;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The durable store: a {@link MemoryStore} for fast reads, backed by a {@link WriteAheadLog}.
 *
 * <p>Every write goes to the log first and to memory second ("write-ahead"), under one write lock.
 * The lock matters: without it two concurrent SETs of the same key could reach the log as A, B but
 * memory as B, A, and a restart would then "change" the value. Reads skip this lock entirely.
 */
public final class KVault implements Closeable {

    public static final String LOG_FILE = "kvault.wal";
    static final int MAX_KEY_LENGTH = 256;
    static final int MAX_VALUE_LENGTH = 64 * 1024;
    private static final long BACKGROUND_PERIOD_MS = 1000;

    /** Settings for opening a store. */
    public record Config(Path dataDir, int maxEntries, WriteAheadLog.FsyncPolicy fsync,
                         long compactAfterBytes, Clock clock) {
        public static Config defaults(Path dataDir) {
            return new Config(dataDir, 100_000, WriteAheadLog.FsyncPolicy.EVERY_SECOND,
                    8L * 1024 * 1024, Clock.SYSTEM);
        }

        public Config withMaxEntries(int value) {
            return new Config(dataDir, value, fsync, compactAfterBytes, clock);
        }

        public Config withFsync(WriteAheadLog.FsyncPolicy value) {
            return new Config(dataDir, maxEntries, value, compactAfterBytes, clock);
        }

        public Config withCompactAfterBytes(long value) {
            return new Config(dataDir, maxEntries, fsync, value, clock);
        }

        public Config withClock(Clock value) {
            return new Config(dataDir, maxEntries, fsync, compactAfterBytes, value);
        }
    }

    private final MemoryStore memory;
    private final WriteAheadLog log;
    private final Config config;
    private final ReentrantLock writeLock = new ReentrantLock();
    private final ScheduledExecutorService background;
    private final int recoveredRecords;
    private volatile long nextCompactionAt;

    private KVault(Config config, MemoryStore memory, WriteAheadLog log, int recoveredRecords) {
        this.config = config;
        this.memory = memory;
        this.log = log;
        this.recoveredRecords = recoveredRecords;
        this.nextCompactionAt = config.compactAfterBytes();
        this.background = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "kvault-background");
            thread.setDaemon(true);
            return thread;
        });
        background.scheduleAtFixedRate(this::backgroundTick,
                BACKGROUND_PERIOD_MS, BACKGROUND_PERIOD_MS, TimeUnit.MILLISECONDS);
    }

    /** Opens the store in config.dataDir, replaying its log to rebuild the in-memory state. */
    public static KVault open(Config config) throws IOException {
        WriteAheadLog.Opened opened = WriteAheadLog.open(
                config.dataDir().resolve(LOG_FILE), config.fsync());
        MemoryStore memory = new MemoryStore(config.maxEntries(), config.clock());
        long now = config.clock().nowMillis();
        for (LogRecord record : opened.records()) {
            switch (record) {
                case LogRecord.Put put -> {
                    MemoryStore.Entry entry = new MemoryStore.Entry(put.value(), put.expiresAtMillis());
                    if (!entry.isExpired(now)) {
                        memory.put(put.key(), entry);
                    } else {
                        memory.delete(put.key()); // an older live value must not resurface
                    }
                }
                case LogRecord.Delete delete -> memory.delete(delete.key());
            }
        }
        return new KVault(config, memory, opened.log(), opened.records().size());
    }

    public Optional<String> get(String key) {
        validateKey(key);
        return memory.get(key);
    }

    public void put(String key, String value) {
        putWithExpiry(key, value, MemoryStore.Entry.NO_EXPIRY);
    }

    public void put(String key, String value, long ttlMillis) {
        if (ttlMillis <= 0) {
            throw new IllegalArgumentException("ttl must be positive");
        }
        putWithExpiry(key, value, config.clock().nowMillis() + ttlMillis);
    }

    public boolean delete(String key) {
        validateKey(key);
        writeLock.lock();
        try {
            log.append(new LogRecord.Delete(key));
            return memory.delete(key);
        } finally {
            writeLock.unlock();
        }
    }

    public Optional<Long> ttlMillis(String key) {
        validateKey(key);
        return memory.ttlMillis(key);
    }

    public Stats stats() {
        return memory.stats();
    }

    public long logBytes() {
        return log.sizeBytes();
    }

    public int recoveredRecords() {
        return recoveredRecords;
    }

    /** Rewrites the log to hold only the live entries. Blocks writers while it runs. */
    public void compact() {
        writeLock.lock();
        try {
            List<LogRecord> snapshot = memory.liveEntries().stream()
                    .map(KVault::toRecord)
                    .toList();
            log.rewrite(snapshot);
            nextCompactionAt = Math.max(config.compactAfterBytes(), log.sizeBytes() * 2);
        } catch (IOException e) {
            throw new UncheckedIOException("compaction failed", e);
        } finally {
            writeLock.unlock();
        }
    }

    @Override
    public void close() throws IOException {
        background.shutdownNow();
        writeLock.lock();
        try {
            log.close();
        } finally {
            writeLock.unlock();
        }
    }

    private void putWithExpiry(String key, String value, long expiresAt) {
        validateKey(key);
        validateValue(value);
        writeLock.lock();
        try {
            log.append(new LogRecord.Put(key, value, expiresAt));
            memory.put(key, new MemoryStore.Entry(value, expiresAt));
        } finally {
            writeLock.unlock();
        }
        if (log.sizeBytes() >= nextCompactionAt) {
            compact();
        }
    }

    private void backgroundTick() {
        try {
            memory.sweepExpired();
            log.sync();
        } catch (RuntimeException e) {
            // A failed tick must not kill the scheduler; the next tick retries.
            System.err.println("kvault: background task failed: " + e.getMessage());
        }
    }

    private static LogRecord toRecord(Map.Entry<String, MemoryStore.Entry> entry) {
        MemoryStore.Entry value = entry.getValue();
        return new LogRecord.Put(entry.getKey(), value.value(), value.expiresAtMillis());
    }

    static void validateKey(String key) {
        if (key == null || key.isEmpty() || key.length() > MAX_KEY_LENGTH) {
            throw new IllegalArgumentException("key must be 1-" + MAX_KEY_LENGTH + " characters");
        }
        if (key.chars().anyMatch(Character::isWhitespace)) {
            throw new IllegalArgumentException("key must not contain whitespace");
        }
    }

    static void validateValue(String value) {
        if (value == null || value.length() > MAX_VALUE_LENGTH) {
            throw new IllegalArgumentException("value must be at most " + MAX_VALUE_LENGTH + " characters");
        }
    }
}

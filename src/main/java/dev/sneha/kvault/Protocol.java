package dev.sneha.kvault;

import java.util.Locale;

/**
 * Line-based text protocol, one command per line, one response line back.
 *
 * <pre>
 *   PING                     -> PONG
 *   SET key value...         -> OK            (value is the rest of the line, may contain spaces)
 *   SETEX key seconds value  -> OK
 *   GET key                  -> VALUE value | NIL
 *   DEL key                  -> INT 1 | INT 0
 *   TTL key                  -> INT seconds | INT -1 (no expiry) | INT -2 (missing)
 *   STATS                    -> STATS size=.. hits=.. misses=.. evictions=.. expirations=..
 *   COMPACT                  -> OK
 *   anything invalid         -> ERR message
 * </pre>
 *
 * <p>Kept free of sockets so every command can be unit-tested as a plain function.
 */
public final class Protocol {

    private static final long MILLIS_PER_SECOND = 1000;
    private static final long MAX_TTL_SECONDS = 10L * 365 * 24 * 3600;

    private final KVault store;

    public Protocol(KVault store) {
        this.store = store;
    }

    public String handle(String line) {
        String trimmed = line.strip();
        if (trimmed.isEmpty()) {
            return "ERR empty command";
        }
        String[] parts = trimmed.split(" ", 2);
        String command = parts[0].toUpperCase(Locale.ROOT);
        String rest = parts.length > 1 ? parts[1] : "";
        try {
            return switch (command) {
                case "PING" -> "PONG";
                case "GET" -> store.get(single(rest)).map(v -> "VALUE " + v).orElse("NIL");
                case "SET" -> set(rest);
                case "SETEX" -> setex(rest);
                case "DEL" -> "INT " + (store.delete(single(rest)) ? 1 : 0);
                case "TTL" -> "INT " + ttlSeconds(single(rest));
                case "STATS" -> stats();
                case "COMPACT" -> {
                    store.compact();
                    yield "OK";
                }
                default -> "ERR unknown command '" + command + "'";
            };
        } catch (IllegalArgumentException e) {
            return "ERR " + e.getMessage();
        } catch (RuntimeException e) {
            // Never leak internals (paths, stack traces) to a network client.
            System.err.println("kvault: command failed: " + e);
            return "ERR internal error";
        }
    }

    private String set(String rest) {
        String[] kv = rest.split(" ", 2);
        if (kv.length < 2) {
            throw new IllegalArgumentException("usage: SET key value");
        }
        store.put(kv[0], kv[1]);
        return "OK";
    }

    private String setex(String rest) {
        String[] parts = rest.split(" ", 3);
        if (parts.length < 3) {
            throw new IllegalArgumentException("usage: SETEX key seconds value");
        }
        long seconds;
        try {
            seconds = Long.parseLong(parts[1]);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("seconds must be a whole number");
        }
        if (seconds <= 0 || seconds > MAX_TTL_SECONDS) {
            throw new IllegalArgumentException("seconds must be between 1 and " + MAX_TTL_SECONDS);
        }
        store.put(parts[0], parts[2], seconds * MILLIS_PER_SECOND);
        return "OK";
    }

    private long ttlSeconds(String key) {
        return store.ttlMillis(key)
                .map(ms -> ms < 0 ? -1L : (ms + MILLIS_PER_SECOND - 1) / MILLIS_PER_SECOND)
                .orElse(-2L);
    }

    private String stats() {
        Stats s = store.stats();
        return String.format(Locale.ROOT,
                "STATS size=%d hits=%d misses=%d evictions=%d expirations=%d hit_rate=%.3f",
                s.size(), s.hits(), s.misses(), s.evictions(), s.expirations(), s.hitRate());
    }

    private static String single(String rest) {
        if (rest.isEmpty() || rest.contains(" ")) {
            throw new IllegalArgumentException("expected exactly one key");
        }
        return rest;
    }
}

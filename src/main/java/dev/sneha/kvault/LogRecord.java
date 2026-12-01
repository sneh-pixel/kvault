package dev.sneha.kvault;

/** One change written to the write-ahead log. Sealed so every switch over it is exhaustive. */
public sealed interface LogRecord {

    String key();

    /** Set key to value. expiresAtMillis is absolute (epoch ms) so it survives restarts. */
    record Put(String key, String value, long expiresAtMillis) implements LogRecord {}

    record Delete(String key) implements LogRecord {}
}

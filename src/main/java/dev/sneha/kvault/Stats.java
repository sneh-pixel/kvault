package dev.sneha.kvault;

/** Point-in-time counters, safe to hand to callers because records are immutable. */
public record Stats(long hits, long misses, long evictions, long expirations, int size) {

    public double hitRate() {
        long lookups = hits + misses;
        return lookups == 0 ? 0.0 : (double) hits / lookups;
    }
}

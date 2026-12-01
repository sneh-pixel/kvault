package dev.sneha.kvault;

/** Source of the current time in epoch milliseconds. Injected so tests can control TTLs. */
@FunctionalInterface
public interface Clock {
    long nowMillis();

    Clock SYSTEM = System::currentTimeMillis;
}

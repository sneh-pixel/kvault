package dev.sneha.kvault;

import java.util.concurrent.atomic.AtomicLong;

/** Test clock that only moves when told to, so TTL tests never sleep. */
final class FakeClock implements Clock {
    private final AtomicLong now = new AtomicLong(1_000_000L);

    @Override
    public long nowMillis() {
        return now.get();
    }

    void advance(long millis) {
        now.addAndGet(millis);
    }
}

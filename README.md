# kvault

**A crash-safe key-value server in plain Java 21**, with no frameworks and no runtime dependencies.
Think of a small Redis: an in-memory store with LRU eviction and per-key TTLs, made durable by a
checksummed write-ahead log, served over TCP with one virtual thread per client.

## What it can do

```text
$ java -jar target/kvault-0.1.0.jar --port 6380 --data ./data
kvault listening on 127.0.0.1:6380 (data=./data, recovered 0 log records)

$ ncat localhost 6380          # or: telnet localhost 6380
SET user:42 Sneha Singha
OK
SETEX otp:42 300 482913
OK
GET user:42
VALUE Sneha Singha
TTL otp:42
INT 297
STATS
STATS size=2 hits=1 misses=0 evictions=0 expirations=0 hit_rate=1.000
```

Commands: `PING`, `GET`, `SET`, `SETEX`, `DEL`, `TTL`, `STATS`, `COMPACT`, `QUIT`.

## Verified numbers

| Check | Result |
|---|---|
| Tests | 38 JUnit 5 tests (unit, file-corruption, restart, real-socket, 100 concurrent clients) |
| Coverage | 91.9% lines (JaCoCo; `Main`/`Bench` entry points excluded) |
| Throughput, fsync every second | **~32,000 ops/s**: 50 TCP clients, 80% GET / 20% SET, one round trip per op |
| Throughput, fsync every write | ~8,800 ops/s (each SET waits for the disk) |
| Kill -9 test | 1,000 SETs + 1 SETEX, force-killed, restarted: all 1,001 recovered, TTL still counting down |

Benchmarks were run on a laptop (Windows 11, JDK 21) with `java -cp target/classes dev.sneha.kvault.Bench 50 20000`.
Your numbers will differ.

## Architecture

```
 client ──TCP──► Server (virtual thread per connection, bounded line reader, 1024-conn cap)
                    │
                    ▼
                 Protocol (parse + validate, pure function → easy to unit test)
                    │
                    ▼
                 KVault ── write lock ──► 1. WriteAheadLog.append  (CRC32 frame, fsync policy)
                    │                     2. MemoryStore.put        (LRU + TTL)
                    │
                    └── background thread: sweep expired keys, fsync, compaction trigger
```

### The write path, and why the order matters
1. Validate key/value (no whitespace in keys, ≤256 chars; values ≤64 KB).
2. Take the write lock.
3. **Append to the log first** (write-ahead). If the process dies after this, replay restores it.
4. Apply to memory.
5. Release the lock. If the log is over its size budget, compact.

The lock stops two SETs of one key from reaching the log as A, B but memory as B, A, which would
make a restart silently change the value.

### Log format and crash recovery
```
[int payloadLength][int crc32][byte type][long expiresAt][int keyLen][key][int valueLen][value]
```
On startup the log is replayed frame by frame. A frame whose length runs past the end of the file
(a **torn write**) or whose CRC doesn't match (**corruption**) ends the replay, and the file is
truncated to the last good frame. Both cases have tests that cut and bit-flip real files.

### Compaction
A log that only grows would replay forever. When it passes a size budget, the live entries are
written to `kvault.wal.compact`, fsynced, and **atomically renamed** over the log. A crash at any
moment leaves either the full old log or the full new one.

### TTLs
Stored as absolute epoch-ms, so a key with 30 s left still expires on time after a restart. Expired
keys are removed lazily on access and by a once-a-second sweep (the same approach as Redis).
Expired writes are not replayed, and they also don't resurrect an older permanent value.

### Durability trade-off (`--fsync`)
| Policy | Loses on power cut | Speed |
|---|---|---|
| `always` | nothing acknowledged | slower: fsync per write |
| `everysec` (default) | up to ~1 s of writes | ~3.7× faster here |

## Build and run

```bash
mvn test                 # 38 tests + JaCoCo report in target/site/jacoco/index.html
mvn package              # target/kvault-0.1.0.jar
java -jar target/kvault-0.1.0.jar --port 6380 --data ./data --max-entries 100000 --fsync everysec
java -cp target/classes dev.sneha.kvault.Bench 50 20000
```

Needs JDK 21+ and Maven 3.9+.

## Code map

| File | Responsibility |
|---|---|
| `MemoryStore` | LRU via access-ordered `LinkedHashMap`, TTL, hit/miss/eviction counters |
| `WriteAheadLog` | binary framing, CRC32, torn-write recovery, fsync policy, atomic rewrite |
| `LogRecord` | sealed `Put` / `Delete` types, matched exhaustively with Java 21 `switch` |
| `KVault` | ties log + memory together; recovery, write lock, compaction, background tasks |
| `Protocol` | text command parsing and validation, no I/O |
| `Server` / `KvClient` | TCP with virtual threads, line-length and connection limits |
| `Clock` | injected time source; tests use `FakeClock` so TTL tests never sleep |

## Limitations and next steps
- One global write lock: writes are serialised. Next step: shard the keyspace into N stores.
- LRU eviction isn't logged, so after a restart replay re-applies the same capacity limit.
- No auth or TLS: binds to 127.0.0.1 only on purpose.
- Replication (ship the log to a follower) is the natural next feature.

MIT licensed.

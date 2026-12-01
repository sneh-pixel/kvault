package dev.sneha.kvault;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

/**
 * Append-only log of every change, so the in-memory state can be rebuilt after a crash.
 *
 * <p>On-disk frame: {@code [int payloadLength][int crc32(payload)][payload]}, where the payload is
 * {@code [byte type][long expiresAt][int keyLen][key][int valueLen][value]} (valueLen -1 for a
 * delete). The checksum catches torn or corrupted writes: replay stops at the first bad frame and
 * truncates the file there, so a crash mid-write loses at most that one unfinished change.
 */
public final class WriteAheadLog implements Closeable {

    /** When to force written bytes from the OS page cache to the physical disk. */
    public enum FsyncPolicy {
        /** fsync after every write: no acknowledged write is ever lost, slowest. */
        ALWAYS,
        /** fsync once a second from a background thread: up to ~1 s of writes at risk. */
        EVERY_SECOND
    }

    private static final int HEADER_BYTES = Integer.BYTES * 2;
    private static final byte TYPE_PUT = 1;
    private static final byte TYPE_DELETE = 2;
    private static final int NO_VALUE = -1;
    static final int MAX_PAYLOAD_BYTES = 1 << 20;

    private final Path path;
    private final FsyncPolicy policy;
    private FileChannel channel;
    private boolean dirty;

    private WriteAheadLog(Path path, FsyncPolicy policy, FileChannel channel) {
        this.path = path;
        this.policy = policy;
        this.channel = channel;
    }

    /** Opens (or creates) the log, returning it together with every intact record it held. */
    public static Opened open(Path path, FsyncPolicy policy) throws IOException {
        Files.createDirectories(path.toAbsolutePath().getParent());
        FileChannel channel = FileChannel.open(path,
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        List<LogRecord> records = new ArrayList<>();
        long validEnd = readAll(channel, records);
        if (validEnd < channel.size()) {
            channel.truncate(validEnd);
            channel.force(true);
        }
        channel.position(validEnd);
        return new Opened(new WriteAheadLog(path, policy, channel), List.copyOf(records),
                validEnd);
    }

    /** A freshly opened log plus what was recovered from it. */
    public record Opened(WriteAheadLog log, List<LogRecord> records, long recoveredBytes) {}

    public synchronized void append(LogRecord record) {
        try {
            ByteBuffer frame = encode(record);
            while (frame.hasRemaining()) {
                channel.write(frame);
            }
            if (policy == FsyncPolicy.ALWAYS) {
                channel.force(false);
            } else {
                dirty = true;
            }
        } catch (IOException e) {
            throw new UncheckedIOException("failed to append to " + path, e);
        }
    }

    /** Flush pending writes to disk. Called by the background syncer under EVERY_SECOND. */
    public synchronized void sync() {
        if (!dirty) {
            return;
        }
        try {
            channel.force(false);
            dirty = false;
        } catch (IOException e) {
            throw new UncheckedIOException("failed to fsync " + path, e);
        }
    }

    public synchronized long sizeBytes() {
        try {
            return channel.size();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Compaction: replace the whole log with just {@code snapshot}. Written to a temp file, fsynced,
     * then atomically renamed over the old log, so a crash at any point leaves either the complete
     * old log or the complete new one, never a mix.
     */
    public synchronized void rewrite(List<LogRecord> snapshot) throws IOException {
        Path temp = path.resolveSibling(path.getFileName() + ".compact");
        try (FileChannel out = FileChannel.open(temp, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            for (LogRecord record : snapshot) {
                ByteBuffer frame = encode(record);
                while (frame.hasRemaining()) {
                    out.write(frame);
                }
            }
            out.force(true);
        }
        channel.close();
        Files.move(temp, path, StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
        channel = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
        channel.position(channel.size());
        dirty = false;
    }

    @Override
    public synchronized void close() throws IOException {
        if (channel.isOpen()) {
            channel.force(false);
            channel.close();
        }
    }

    static ByteBuffer encode(LogRecord record) {
        byte[] key = record.key().getBytes(StandardCharsets.UTF_8);
        byte[] value = switch (record) {
            case LogRecord.Put put -> put.value().getBytes(StandardCharsets.UTF_8);
            case LogRecord.Delete ignored -> null;
        };
        long expiresAt = record instanceof LogRecord.Put put ? put.expiresAtMillis() : 0L;
        int payloadLength = 1 + Long.BYTES + Integer.BYTES + key.length + Integer.BYTES
                + (value == null ? 0 : value.length);
        if (payloadLength > MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("record too large: " + payloadLength + " bytes");
        }
        ByteBuffer payload = ByteBuffer.allocate(payloadLength);
        payload.put(value == null ? TYPE_DELETE : TYPE_PUT)
                .putLong(expiresAt)
                .putInt(key.length).put(key)
                .putInt(value == null ? NO_VALUE : value.length);
        if (value != null) {
            payload.put(value);
        }
        payload.flip();
        CRC32 crc = new CRC32();
        crc.update(payload.duplicate());
        ByteBuffer frame = ByteBuffer.allocate(HEADER_BYTES + payloadLength);
        frame.putInt(payloadLength).putInt((int) crc.getValue()).put(payload).flip();
        return frame;
    }

    /** Reads frames until EOF or the first damaged one; returns the offset after the last good one. */
    private static long readAll(FileChannel channel, List<LogRecord> into) throws IOException {
        long position = 0;
        long size = channel.size();
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        while (position + HEADER_BYTES <= size) {
            header.clear();
            channel.read(header, position);
            header.flip();
            int length = header.getInt();
            int expectedCrc = header.getInt();
            if (length <= 0 || length > MAX_PAYLOAD_BYTES || position + HEADER_BYTES + length > size) {
                break; // torn write: header made it to disk, payload did not
            }
            ByteBuffer payload = ByteBuffer.allocate(length);
            channel.read(payload, position + HEADER_BYTES);
            payload.flip();
            CRC32 crc = new CRC32();
            crc.update(payload.duplicate());
            if ((int) crc.getValue() != expectedCrc) {
                break; // corrupted bytes
            }
            into.add(decode(payload));
            position += HEADER_BYTES + length;
        }
        return position;
    }

    private static LogRecord decode(ByteBuffer payload) {
        byte type = payload.get();
        long expiresAt = payload.getLong();
        String key = readString(payload, payload.getInt());
        int valueLength = payload.getInt();
        if (type == TYPE_DELETE) {
            return new LogRecord.Delete(key);
        }
        return new LogRecord.Put(key, readString(payload, valueLength), expiresAt);
    }

    private static String readString(ByteBuffer buffer, int length) {
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}

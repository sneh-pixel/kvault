package dev.sneha.kvault;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WriteAheadLogTest {

    @TempDir
    Path dir;

    private Path file() {
        return dir.resolve("test.wal");
    }

    private void write(LogRecord... records) throws IOException {
        try (WriteAheadLog log = WriteAheadLog.open(file(), WriteAheadLog.FsyncPolicy.ALWAYS).log()) {
            for (LogRecord record : records) {
                log.append(record);
            }
        }
    }

    @Test
    @DisplayName("records survive close and reopen, including unicode and spaces")
    void roundTrip() throws IOException {
        List<LogRecord> written = List.of(
                new LogRecord.Put("city", "Vadodara, Gujarat", 0L),
                new LogRecord.Put("greeting", "नमस्ते 👋", 42L),
                new LogRecord.Delete("city"));
        write(written.toArray(LogRecord[]::new));

        assertEquals(written, WriteAheadLog.open(file(), WriteAheadLog.FsyncPolicy.ALWAYS).records());
    }

    @Test
    @DisplayName("a torn final write is dropped and the file truncated to the last good record")
    void recoversFromTornWrite() throws IOException {
        write(new LogRecord.Put("a", "1", 0L), new LogRecord.Put("b", "2", 0L));
        long goodLength = Files.size(file());
        // Simulate a crash halfway through writing a third record.
        byte[] partial = WriteAheadLog.encode(new LogRecord.Put("c", "3", 0L)).array();
        try (RandomAccessFile raf = new RandomAccessFile(file().toFile(), "rw")) {
            raf.seek(goodLength);
            raf.write(partial, 0, partial.length / 2);
        }

        WriteAheadLog.Opened opened = WriteAheadLog.open(file(), WriteAheadLog.FsyncPolicy.ALWAYS);
        opened.log().close();

        assertEquals(2, opened.records().size());
        assertEquals(goodLength, Files.size(file()));
    }

    @Test
    @DisplayName("a flipped bit fails the checksum and stops replay there")
    void detectsCorruption() throws IOException {
        write(new LogRecord.Put("a", "1", 0L), new LogRecord.Put("b", "2", 0L));
        try (RandomAccessFile raf = new RandomAccessFile(file().toFile(), "rw")) {
            long lastByte = raf.length() - 1;
            raf.seek(lastByte);
            int original = raf.read();
            raf.seek(lastByte);
            raf.write(original ^ 0x01);
        }

        List<LogRecord> records = WriteAheadLog.open(file(), WriteAheadLog.FsyncPolicy.ALWAYS).records();

        assertEquals(List.of(new LogRecord.Put("a", "1", 0L)), records);
    }

    @Test
    @DisplayName("rewrite replaces the log with a compact snapshot")
    void rewriteCompacts() throws IOException {
        WriteAheadLog log = WriteAheadLog.open(file(), WriteAheadLog.FsyncPolicy.EVERY_SECOND).log();
        for (int i = 0; i < 100; i++) {
            log.append(new LogRecord.Put("k", "v" + i, 0L));
        }
        long before = log.sizeBytes();
        log.rewrite(List.of(new LogRecord.Put("k", "v99", 0L)));
        log.append(new LogRecord.Put("j", "after", 0L));
        log.sync();
        log.close();

        assertTrue(Files.size(file()) < before / 10);
        assertEquals(
                List.of(new LogRecord.Put("k", "v99", 0L), new LogRecord.Put("j", "after", 0L)),
                WriteAheadLog.open(file(), WriteAheadLog.FsyncPolicy.ALWAYS).records());
    }

    @Test
    void rejectsOversizedRecords() {
        String huge = "x".repeat(WriteAheadLog.MAX_PAYLOAD_BYTES);
        assertThrows(IllegalArgumentException.class,
                () -> WriteAheadLog.encode(new LogRecord.Put("k", huge, 0L)));
    }

    @Test
    void emptyFileOpensClean() throws IOException {
        WriteAheadLog.Opened opened = WriteAheadLog.open(file(), WriteAheadLog.FsyncPolicy.ALWAYS);
        opened.log().close();
        assertEquals(List.of(), opened.records());
        assertEquals(0L, opened.recoveredBytes());
    }
}

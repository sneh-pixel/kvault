package dev.sneha.kvault;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;

/** Entry point: {@code java -jar kvault.jar [--port 6380] [--data ./data] [--max-entries N] [--fsync always|everysec]}. */
public final class Main {

    private static final int DEFAULT_PORT = 6380;

    private Main() {}

    public static void main(String[] args) throws IOException, InterruptedException {
        int port = DEFAULT_PORT;
        KVault.Config config = KVault.Config.defaults(Path.of("data"));
        for (int i = 0; i + 1 < args.length; i += 2) {
            String value = args[i + 1];
            switch (args[i]) {
                case "--port" -> port = Integer.parseInt(value);
                case "--data" -> config = new KVault.Config(Path.of(value), config.maxEntries(),
                        config.fsync(), config.compactAfterBytes(), config.clock());
                case "--max-entries" -> config = config.withMaxEntries(Integer.parseInt(value));
                case "--fsync" -> config = config.withFsync(
                        value.toLowerCase(Locale.ROOT).equals("always")
                                ? WriteAheadLog.FsyncPolicy.ALWAYS
                                : WriteAheadLog.FsyncPolicy.EVERY_SECOND);
                default -> {
                    System.err.println("unknown option " + args[i]);
                    System.exit(2);
                }
            }
        }
        KVault store = KVault.open(config);
        Server server = Server.start(store, port);
        System.out.printf("kvault listening on 127.0.0.1:%d (data=%s, recovered %d log records)%n",
                server.port(), config.dataDir().toAbsolutePath(), store.recoveredRecords());

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                server.close();
                store.close(); // flushes the log so a clean Ctrl+C loses nothing
            } catch (IOException e) {
                System.err.println("kvault: shutdown error: " + e.getMessage());
            } finally {
                stopped.countDown();
            }
        }));
        stopped.await();
    }
}

package dev.sneha.kvault;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Throughput benchmark over real TCP sockets: N clients, each on a virtual thread, sending a
 * 20% SET / 80% GET mix. Run with: {@code java -cp target/classes dev.sneha.kvault.Bench [clients] [opsPerClient]}.
 */
public final class Bench {

    private static final int KEY_SPACE = 10_000;
    private static final int WRITE_PERCENT = 20;

    private Bench() {}

    public static void main(String[] args) throws Exception {
        int clients = args.length > 0 ? Integer.parseInt(args[0]) : 50;
        int opsPerClient = args.length > 1 ? Integer.parseInt(args[1]) : 20_000;
        for (WriteAheadLog.FsyncPolicy policy : WriteAheadLog.FsyncPolicy.values()) {
            int ops = policy == WriteAheadLog.FsyncPolicy.ALWAYS ? opsPerClient / 10 : opsPerClient;
            run(policy, clients, ops);
        }
    }

    private static void run(WriteAheadLog.FsyncPolicy policy, int clients, int opsPerClient)
            throws Exception {
        Path dir = Files.createTempDirectory("kvault-bench");
        KVault.Config config = KVault.Config.defaults(dir).withFsync(policy);
        try (KVault store = KVault.open(config); Server server = Server.start(store, 0);
             ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            long started = System.nanoTime();
            List<Future<Void>> results = new ArrayList<>();
            for (int c = 0; c < clients; c++) {
                results.add(pool.submit(() -> {
                    client(server.port(), opsPerClient);
                    return null;
                }));
            }
            for (Future<Void> result : results) {
                result.get();
            }
            double seconds = (System.nanoTime() - started) / 1e9;
            long total = (long) clients * opsPerClient;
            System.out.printf("fsync=%-12s clients=%-4d ops=%-8d %,10.0f ops/s  %s%n",
                    policy, clients, total, total / seconds, store.stats());
        }
    }

    private static void client(int port, int ops) throws IOException {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        try (KvClient client = new KvClient("127.0.0.1", port)) {
            for (int i = 0; i < ops; i++) {
                String key = "key" + random.nextInt(KEY_SPACE);
                String response = random.nextInt(100) < WRITE_PERCENT
                        ? client.send("SET " + key + " value-" + i)
                        : client.send("GET " + key);
                if (response.startsWith("ERR")) {
                    throw new IllegalStateException(response);
                }
            }
        }
    }
}

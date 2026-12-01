package dev.sneha.kvault;

import java.io.BufferedReader;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

/**
 * TCP server: one Java 21 virtual thread per connection.
 *
 * <p>Virtual threads make the simple blocking style (read a line, answer it) scale to thousands of
 * idle connections without an event loop, because a blocked virtual thread does not hold an OS
 * thread. Limits on line length and connection count protect the server from a single bad client.
 */
public final class Server implements Closeable {

    static final int MAX_LINE_CHARS = KVault.MAX_VALUE_LENGTH + 512;
    static final int MAX_CONNECTIONS = 1024;

    private final ServerSocket socket;
    private final Protocol protocol;
    private final ExecutorService connections = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore slots = new Semaphore(MAX_CONNECTIONS);
    private final Thread acceptor;

    private Server(ServerSocket socket, Protocol protocol) {
        this.socket = socket;
        this.protocol = protocol;
        this.acceptor = Thread.ofPlatform().name("kvault-accept").unstarted(this::acceptLoop);
    }

    /** Starts listening on localhost. Port 0 picks a free port (used by tests). */
    public static Server start(KVault store, int port) throws IOException {
        ServerSocket socket = new ServerSocket(port, 128, InetAddress.getLoopbackAddress());
        Server server = new Server(socket, new Protocol(store));
        server.acceptor.start();
        return server;
    }

    public int port() {
        return socket.getLocalPort();
    }

    private void acceptLoop() {
        while (!socket.isClosed()) {
            try {
                Socket client = socket.accept();
                if (!slots.tryAcquire()) {
                    reject(client);
                    continue;
                }
                connections.submit(() -> {
                    try (client) {
                        serve(client);
                    } catch (IOException e) {
                        // client went away mid-request; nothing to clean up beyond the socket
                    } finally {
                        slots.release();
                    }
                });
            } catch (SocketException e) {
                return; // socket closed by close()
            } catch (IOException e) {
                System.err.println("kvault: accept failed: " + e.getMessage());
            }
        }
    }

    private void serve(Socket client) throws IOException {
        BufferedReader in = new BufferedReader(
                new InputStreamReader(client.getInputStream(), StandardCharsets.UTF_8));
        Writer out = new OutputStreamWriter(client.getOutputStream(), StandardCharsets.UTF_8);
        while (true) {
            String line = readBoundedLine(in);
            if (line == null || line.strip().equalsIgnoreCase("QUIT")) {
                return;
            }
            String response = line.length() > MAX_LINE_CHARS
                    ? "ERR line too long"
                    : protocol.handle(line);
            out.write(response.replace('\n', ' ') + "\n");
            out.flush();
            if (line.length() > MAX_LINE_CHARS) {
                return; // don't keep reading the rest of an oversized line
            }
        }
    }

    /** Like readLine, but stops collecting after MAX_LINE_CHARS + 1 so memory stays bounded. */
    private static String readBoundedLine(BufferedReader in) throws IOException {
        StringBuilder line = new StringBuilder();
        int ch;
        while ((ch = in.read()) != -1) {
            if (ch == '\n') {
                return stripCarriageReturn(line);
            }
            if (line.length() <= MAX_LINE_CHARS) {
                line.append((char) ch);
            } else {
                return line.toString();
            }
        }
        return line.isEmpty() ? null : stripCarriageReturn(line);
    }

    private static String stripCarriageReturn(StringBuilder line) {
        int last = line.length() - 1;
        return last >= 0 && line.charAt(last) == '\r' ? line.substring(0, last) : line.toString();
    }

    private static void reject(Socket client) {
        try (client; Writer out = new OutputStreamWriter(client.getOutputStream(),
                StandardCharsets.UTF_8)) {
            out.write("ERR server busy\n");
        } catch (IOException ignored) {
            // the rejected client is already gone
        }
    }

    @Override
    public void close() throws IOException {
        socket.close();
        connections.shutdownNow();
        try {
            acceptor.join(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}

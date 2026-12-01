package dev.sneha.kvault;

import java.io.BufferedReader;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/** Minimal blocking client: send one command line, read one response line. */
public final class KvClient implements Closeable {

    private final Socket socket;
    private final BufferedReader in;
    private final Writer out;

    public KvClient(String host, int port) throws IOException {
        this.socket = new Socket(host, port);
        this.socket.setTcpNoDelay(true);
        this.in = new BufferedReader(
                new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        this.out = new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8);
    }

    public String send(String command) throws IOException {
        out.write(command + "\n");
        out.flush();
        String response = in.readLine();
        if (response == null) {
            throw new IOException("server closed the connection");
        }
        return response;
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}

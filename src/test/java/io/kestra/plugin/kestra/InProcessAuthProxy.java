package io.kestra.plugin.kestra;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import com.sun.net.httpserver.HttpServer;

/**
 * Minimal HTTP forward proxy for plain-HTTP targets that answers 407 until it receives the expected
 * Basic {@code Proxy-Authorization}. Every authenticated request is forwarded to a stub Kestra server,
 * whatever host the request names, so a passing call proves the proxy was the only way out.
 */
final class InProcessAuthProxy implements AutoCloseable {
    private final ServerSocket serverSocket;
    private final HttpServer target;
    private final String expectedAuthorization;
    private final AtomicInteger challenges = new AtomicInteger();
    private final AtomicInteger forwarded = new AtomicInteger();
    private final List<String> targetAuthorizations = new CopyOnWriteArrayList<>();

    InProcessAuthProxy(String username, String password, String targetBody) throws IOException {
        this(username, password, 200, targetBody);
    }

    InProcessAuthProxy(String username, String password, int targetStatus, String targetBody) throws IOException {
        this.expectedAuthorization = "Basic " + Base64.getEncoder().encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));

        target = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        target.createContext("/", exchange ->
        {
            var authorization = exchange.getRequestHeaders().getFirst("Authorization");
            targetAuthorizations.add(authorization == null ? "" : authorization);
            var body = targetBody.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            if (targetStatus >= 300 && targetStatus < 400) {
                exchange.getResponseHeaders().add("Location", "http://127.0.0.1:1/elsewhere");
            }
            exchange.sendResponseHeaders(targetStatus, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        target.start();

        serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        var acceptor = new Thread(this::acceptLoop, "in-process-auth-proxy");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    int port() {
        return serverSocket.getLocalPort();
    }

    int challenges() {
        return challenges.get();
    }

    int forwarded() {
        return forwarded.get();
    }

    /** The {@code Authorization} headers the Kestra stub received, which the proxy must pass through untouched. */
    List<String> targetAuthorizations() {
        return new ArrayList<>(targetAuthorizations);
    }

    @Override
    public void close() throws IOException {
        serverSocket.close();
        target.stop(0);
    }

    private void acceptLoop() {
        while (!serverSocket.isClosed()) {
            try {
                var client = serverSocket.accept();
                var handler = new Thread(() -> handle(client), "in-process-auth-proxy-conn");
                handler.setDaemon(true);
                handler.start();
            } catch (IOException e) {
                return;
            }
        }
    }

    private void handle(Socket client) {
        try (client) {
            var in = client.getInputStream();
            var out = client.getOutputStream();
            String head;
            while ((head = readHead(in)) != null) {
                var lines = head.split("\r\n");
                var requestLine = lines[0].split(" ");
                var authorization = headerValue(lines, "Proxy-Authorization");

                if (!expectedAuthorization.equals(authorization)) {
                    challenges.incrementAndGet();
                    out.write(("HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\nContent-Length: 0\r\n\r\n")
                        .getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    continue;
                }

                forwarded.incrementAndGet();
                forward(requestLine[0], URI.create(requestLine[1]), lines, out);
                return;
            }
        } catch (IOException ignored) {
            // the client closes the connection once it has its answer
        }
    }

    private void forward(String method, URI uri, String[] requestLines, OutputStream clientOut) throws IOException {
        var path = uri.getRawPath() == null || uri.getRawPath().isEmpty() ? "/" : uri.getRawPath();
        if (uri.getRawQuery() != null) {
            path += "?" + uri.getRawQuery();
        }

        try (var upstream = new Socket(InetAddress.getLoopbackAddress(), target.getAddress().getPort())) {
            var request = new StringBuilder(method).append(' ').append(path).append(" HTTP/1.1\r\n")
                .append("Host: 127.0.0.1:").append(target.getAddress().getPort()).append("\r\n");
            for (var i = 1; i < requestLines.length; i++) {
                var name = requestLines[i].toLowerCase();
                if (!name.startsWith("proxy-") && !name.startsWith("host:") && !name.startsWith("connection:")) {
                    request.append(requestLines[i]).append("\r\n");
                }
            }
            request.append("Connection: close\r\n\r\n");
            upstream.getOutputStream().write(request.toString().getBytes(StandardCharsets.ISO_8859_1));
            upstream.getOutputStream().flush();
            upstream.getInputStream().transferTo(clientOut);
            clientOut.flush();
        }
    }

    private static String headerValue(String[] lines, String name) {
        var prefix = name.toLowerCase() + ":";
        for (var line : lines) {
            if (line.toLowerCase().startsWith(prefix)) {
                return line.substring(prefix.length()).trim();
            }
        }
        return null;
    }

    private static String readHead(InputStream in) throws IOException {
        var buffer = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1) {
            buffer.write(b);
            var bytes = buffer.size();
            if (bytes >= 4) {
                var data = buffer.toByteArray();
                if (data[bytes - 4] == '\r' && data[bytes - 3] == '\n' && data[bytes - 2] == '\r' && data[bytes - 1] == '\n') {
                    return new String(data, 0, bytes - 4, StandardCharsets.ISO_8859_1);
                }
            }
        }
        return null;
    }
}

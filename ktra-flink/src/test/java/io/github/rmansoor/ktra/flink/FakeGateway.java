// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.flink;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

/** A local stand-in for the Flink SQL Gateway REST API. */
final class FakeGateway implements AutoCloseable {

    record Call(String method, String path, String authorization, String body) {
    }

    final List<Call> calls = new CopyOnWriteArrayList<>();
    /** The state of the n-th poll (0 first) for the statement with the given text. */
    Function<String, Function<Integer, String>> script = sql -> n -> n == 0 ? "RUNNING" : "FINISHED";
    /** Rows returned as the result of a finished statement, such as SHOW JOBS. */
    volatile List<List<String>> resultRows = List.of();
    private final List<String> statements = new ArrayList<>();
    private final List<String> lastState = new ArrayList<>();
    private final List<Integer> polls = new ArrayList<>();
    private final HttpServer server;

    FakeGateway() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", this::handle);
        server.start();
    }

    URI uri() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    private synchronized void handle(HttpExchange ex) throws IOException {
        String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        String path = ex.getRequestURI().getPath();
        String method = ex.getRequestMethod();
        calls.add(new Call(method, path, ex.getRequestHeaders().getFirst("Authorization"), body));
        int code = 200;
        String json;
        if (path.equals("/v3/sessions") && method.equals("POST")) {
            json = "{\"sessionHandle\":\"aaaaaaaa-0000-0000-0000-000000000001\"}";
        } else if (path.endsWith("/statements") && method.equals("POST")) {
            String sql = body.replaceAll("(?s).*\"statement\":\"(.*?)\"\\}.*", "$1");
            statements.add(sql);
            polls.add(0);
            lastState.add("");
            json = "{\"operationHandle\":\"bbbbbbbb-0000-0000-0000-" + String.format("%012d", statements.size()) + "\"}";
        } else if (path.endsWith("/status")) {
            int idx = Integer.parseInt(path.replaceAll(".*-0*(\\d+)/status", "$1")) - 1;
            int n = polls.get(idx);
            polls.set(idx, n + 1);
            String state = script.apply(statements.get(idx)).apply(n);
            lastState.set(idx, state);
            json = "{\"status\":\"" + state + "\"}";
        } else if (path.contains("/result/") && lastStateOf(path).equals("FINISHED")) {
            String rows = resultRows.stream().map(r -> "{\"kind\":\"INSERT\",\"fields\":" + r.stream()
                    .map(c -> c == null ? "null" : "\"" + c + "\"").collect(java.util.stream.Collectors.joining(",",
                            "[", "]")) + "}").collect(java.util.stream.Collectors.joining(",", "[", "]"));
            json = "{\"resultType\":\"PAYLOAD\",\"jobID\":\"0123456789abcdef0123456789abcdef\","
                    + "\"results\":{\"data\":" + rows + "}}";
        } else if (path.contains("/result/")) {
            code = 500;
            json = "{\"errors\":[\"Internal server error.\",\"<Exception on server side:\\n"
                    + "org.apache.flink.table.gateway.api.utils.SqlGatewayException: Failed to fetchResults.\\n"
                    + "\\tat org.apache.flink.Foo.bar(Foo.java:1)\\n"
                    + "Caused by: org.apache.flink.table.api.ValidationException: Column 'nope' not found\\n"
                    + "\\tat org.apache.flink.Baz.qux(Baz.java:2)\\n\"]}";
        } else if (path.endsWith("/cancel")) {
            json = "{\"status\":\"CANCELED\"}";
        } else if (method.equals("DELETE")) {
            json = "{\"status\":\"CLOSED\"}";
        } else {
            code = 404;
            json = "{\"errors\":[\"not found\"]}";
        }
        byte[] out = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/json");
        ex.sendResponseHeaders(code, out.length);
        ex.getResponseBody().write(out);
        ex.close();
    }

    private String lastStateOf(String path) {
        int idx = Integer.parseInt(path.replaceAll(".*-0*(\\d+)/result/.*", "$1")) - 1;
        return lastState.get(idx);
    }

    @Override
    public void close() {
        server.stop(0);
    }
}

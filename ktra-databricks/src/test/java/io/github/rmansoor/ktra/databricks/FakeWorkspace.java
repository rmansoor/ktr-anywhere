// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.databricks;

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

/** A local stand-in for the parts of a Databricks workspace that the client calls. */
final class FakeWorkspace implements AutoCloseable {

    record Call(String method, String path, String authorization, String body) {
    }

    final List<Call> calls = new CopyOnWriteArrayList<>();
    /** Decides the state reported for the n-th poll (0 = the submit response) of a statement. */
    Function<Integer, String> states = n -> n == 0 ? "RUNNING" : "SUCCEEDED";
    int pollsPerStatement = 0;
    /** Rows returned for a finished statement. */
    volatile List<List<String>> resultRows = List.of();
    private int statements = 0;
    private final List<Integer> polls = new ArrayList<>();
    private final HttpServer server;

    FakeWorkspace() throws IOException {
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
        calls.add(new Call(ex.getRequestMethod(), path, ex.getRequestHeaders().getFirst("Authorization"), body));
        String json;
        int code = 200;
        if (path.equals("/oidc/v1/token")) {
            json = "{\"access_token\":\"oauth-token-1\",\"expires_in\":3600}";
        } else if (path.equals("/api/2.0/sql/statements/") && ex.getRequestMethod().equals("POST")) {
            int id = ++statements;
            polls.add(0);
            json = status("st" + id, states.apply(0), null);
        } else if (path.endsWith("/cancel")) {
            json = "{}";
        } else if (path.startsWith("/api/2.0/sql/statements/")) {
            String id = path.substring("/api/2.0/sql/statements/".length());
            int idx = Integer.parseInt(id.substring(2)) - 1;
            polls.set(idx, polls.get(idx) + 1);
            String state = states.apply(polls.get(idx));
            json = status(id, state, state.equals("FAILED") ? "BAD_REQUEST syntax error near 'x'" : null);
            if (state.equals("SUCCEEDED") && !resultRows.isEmpty()) {
                String rows = resultRows.stream().map(r -> r.stream()
                        .map(c -> c == null ? "null" : "\"" + c + "\"").collect(java.util.stream.Collectors.joining(",",
                                "[", "]"))).collect(java.util.stream.Collectors.joining(",", "[", "]"));
                json = json.substring(0, json.length() - 1) + ",\"result\":{\"data_array\":" + rows + "}}";
            }
        } else {
            code = 404;
            json = "{\"message\":\"no such path\"}";
        }
        byte[] out = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/json");
        ex.sendResponseHeaders(code, out.length);
        ex.getResponseBody().write(out);
        ex.close();
    }

    private static String status(String id, String state, String error) {
        String err = error == null ? "" : ",\"error\":{\"error_code\":\"" + error.split(" ")[0]
                + "\",\"message\":\"" + error.substring(error.indexOf(' ') + 1) + "\"}";
        return "{\"statement_id\":\"" + id + "\",\"status\":{\"state\":\"" + state + "\"" + err + "}}";
    }

    @Override
    public void close() {
        server.stop(0);
    }
}

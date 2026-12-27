// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.databricks;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Client for the Databricks SQL Statement Execution API ({@code /api/2.0/sql/statements}). It works with serverless
 * SQL warehouses, so nothing is installed on a cluster. The bearer token is only put in the request header. It is
 * never logged and never part of an exception message.
 */
public final class StatementClient {

    public enum State { PENDING, RUNNING, SUCCEEDED, FAILED, CANCELED, CLOSED;
        public boolean isTerminal() { return this == SUCCEEDED || this == FAILED || this == CANCELED || this == CLOSED; }
    }

    /** Status of a statement. {@code error} is set only when the state is FAILED. */
    public record Status(String statementId, State state, String error) {
    }

    private static final ObjectMapper JSON = new ObjectMapper();

    private final URI host;
    private final Auth auth;
    private final String warehouseId;
    private final HttpClient http;

    /** @param host workspace URL. It must be https, except for a loopback address used in tests. */
    public StatementClient(URI host, Auth auth, String warehouseId) {
        this(host, auth, warehouseId, HttpClient.newHttpClient());
    }

    StatementClient(URI host, Auth auth, String warehouseId, HttpClient http) {
        validateHost(host);
        if (warehouseId == null || warehouseId.isBlank()) {
            throw new IllegalArgumentException("A SQL warehouse ID is required");
        }
        this.host = host;
        this.auth = auth;
        this.warehouseId = warehouseId;
        this.http = http;
    }

    static void validateHost(URI host) {
        boolean loopback = "127.0.0.1".equals(host.getHost()) || "localhost".equals(host.getHost());
        boolean ok = "https".equals(host.getScheme()) || ("http".equals(host.getScheme()) && loopback);
        if (!ok || host.getUserInfo() != null || host.getHost() == null
                || (host.getPath() != null && !host.getPath().isEmpty() && !host.getPath().equals("/"))
                || host.getQuery() != null) {
            throw new IllegalArgumentException("The workspace host must be an https URL with no user info, path "
                    + "or query");
        }
    }

    /** Submits a statement and returns at once. The status is usually PENDING or RUNNING. */
    public Status submit(String sql) throws IOException {
        ObjectNode body = JSON.createObjectNode();
        body.put("warehouse_id", warehouseId);
        body.put("statement", sql);
        body.put("wait_timeout", "0s");
        return parse(send(request("/api/2.0/sql/statements/").POST(
                HttpRequest.BodyPublishers.ofString(body.toString())).header("Content-Type", "application/json")));
    }

    public Status status(String statementId) throws IOException {
        return parse(send(request("/api/2.0/sql/statements/" + encode(statementId)).GET()));
    }

    /**
     * Runs a statement that returns a small result, waits for it, and returns the rows as text. The first result
     * chunk only. Meant for DESCRIBE and similar statements.
     */
    public List<List<String>> query(String sql, Duration timeout) throws IOException, InterruptedException {
        Status s = submit(sql);
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!s.state().isTerminal()) {
            if (System.nanoTime() > deadline) {
                cancel(s.statementId());
                throw new IOException("The statement did not finish within " + timeout);
            }
            Thread.sleep(1000);
            s = status(s.statementId());
        }
        if (s.state() != State.SUCCEEDED) {
            throw new IOException("The statement " + s.state() + (s.error() == null ? "" : ": " + s.error()));
        }
        JsonNode data = JSON.readTree(send(request("/api/2.0/sql/statements/" + encode(s.statementId())).GET()))
                .path("result").path("data_array");
        List<List<String>> rows = new ArrayList<>();
        for (JsonNode row : data) {
            List<String> cells = new ArrayList<>();
            for (JsonNode cell : row) {
                cells.add(cell.isNull() ? null : cell.asText());
            }
            rows.add(cells);
        }
        return rows;
    }

    public Status cancel(String statementId) throws IOException {
        send(request("/api/2.0/sql/statements/" + encode(statementId) + "/cancel")
                .POST(HttpRequest.BodyPublishers.noBody()));
        return status(statementId);
    }

    private static String encode(String id) {
        if (!id.matches("[A-Za-z0-9_-]+")) {
            throw new IllegalArgumentException("Unexpected statement ID");
        }
        return id;
    }

    private HttpRequest.Builder request(String path) throws IOException {
        return HttpRequest.newBuilder(host.resolve(path))
                .timeout(Duration.ofSeconds(60))
                .header("Authorization", "Bearer " + auth.token().value());
    }

    private String send(HttpRequest.Builder builder) throws IOException {
        HttpRequest req = builder.build();
        try {
            HttpResponse<String> res = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (res.statusCode() / 100 != 2) {
                throw new IOException(req.method() + " " + req.uri().getPath() + " failed with HTTP "
                        + res.statusCode() + errorMessage(res.body()));
            }
            return res.body();
        } catch (java.net.ConnectException | java.net.http.HttpConnectTimeoutException e) {
            throw new IOException("Cannot connect to " + host + " (" + (e.getMessage() == null
                    ? e.getClass().getSimpleName() : e.getMessage()) + ")", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted");
        }
    }

    private static String errorMessage(String body) {
        try {
            String m = JSON.readTree(body).path("message").asText("");
            return m.isEmpty() ? "" : ": " + m;
        } catch (IOException e) {
            return "";
        }
    }

    private static Status parse(String body) throws IOException {
        JsonNode n = JSON.readTree(body);
        String id = n.path("statement_id").asText(null);
        String state = n.path("status").path("state").asText(null);
        if (id == null || state == null) {
            throw new IOException("Unexpected response from the Statement Execution API");
        }
        JsonNode err = n.path("status").path("error");
        String error = err.isMissingNode() ? null
                : (err.path("error_code").asText("") + " " + err.path("message").asText("")).trim();
        return new Status(id, State.valueOf(state), error);
    }
}
